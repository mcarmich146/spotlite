"""Read-only L1C delivery and offline import. No ordering or credentials in products."""
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from hashlib import file_digest, sha256
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, quote, unquote, urlsplit
from zipfile import BadZipFile, ZipFile, ZIP_DEFLATED, ZIP_STORED
import zlib

from .catalog import Item, identifier
from .delivery import _open, _validated
from .transport import API
from ..errors import APIError

_MAX_BYTES = 8 * 1024**3
_MAX_METADATA = 8 * 1024**2
_MAX_ENTRIES = 1024
_MAX_FRAMES = 64
_BLOCK = 1024**2
_FILES = {"analytic": "analytic.tif", "rpc": "analytic_rpc.txt", "cloud": "cloud.tif"}


class DeliveryPending(APIError):
    """The order has no complete set of downloadable L1C deliverables yet."""


@dataclass(frozen=True)
class L1CFrame:
    item_id: str
    outcome_id: str
    datetime: str
    analytic: Path
    rpc: Path | None
    metadata: Path
    cloud: Path | None
    band_order: str | None = None


def _deliveries(client, order, outcome, contract):
    """Require all pages of the exact order/outcome/level before downloading any."""
    path = "/v2/orders/" + quote(order, safe="") + "/deliverables"
    rows = client._control_pages(path, contract=contract, result_keys=("results", "deliverables"),
                                 params={"activity_outcome_id": outcome, "processing_level": "L1C",
                                         "limit": 100})
    expected_contract = contract if contract is not None else client.settings.contract_id
    urls = {}
    pending = not rows
    for row in rows:
        if (not isinstance(row, dict) or row.get("order") != order
                or row.get("activity_outcome_id") != outcome or row.get("processing_level") != "L1C"
                or row.get("contract") not in (None, expected_contract)):
            raise APIError("Delivery does not match the requested L1C order, contract and outcome.")
        if row.get("status") == "PROCESSING":
            pending = True
            continue
        if row.get("status") != "DELIVERED" or row.get("rejected_at"):
            raise APIError("The requested L1C product was rejected or not delivered.")
        key = identifier(row.get("deliverable_id"))
        assets = row.get("assets")
        package = assets.get("delivery") if isinstance(assets, dict) else None
        href = package.get("href") if isinstance(package, dict) else None
        if not isinstance(href, str) or not href:
            raise APIError("L1C delivery is missing its package link.")
        if href.startswith("/assets/"):
            href = API + href
        _validated(href)
        if key in urls or len(urls) >= _MAX_FRAMES:
            raise APIError("Duplicate or excessive L1C deliverables.")
        urls[key] = href
    if pending:
        raise DeliveryPending("L1C delivery is still pending. Check this order again.")
    return urls.values()


def _download(transport, url, contract, output, limit):
    with _open(transport, url, contract) as response:
        if response.status_code != 200:
            raise APIError("L1C package download failed.", response.status_code)
        size = response.headers.get("Content-Length")
        if size is not None and (not re.fullmatch("[0-9]{1,15}", size) or int(size) > limit):
            raise APIError("Invalid or excessive L1C package length.")
        total = 0
        with output.open("xb") as stream:
            os.chmod(output, 0o600)
            for block in response.iter_content(_BLOCK):
                total += len(block)
                if total > limit:
                    raise APIError("L1C transfer budget exceeded.")
                stream.write(block)
        if not total or (size and not response.headers.get("Content-Encoding") and total != int(size)):
            raise APIError("L1C package download is incomplete.")
        return total


def _member_name(name):
    # ZIP member paths are only lookup keys. Never create a provider-supplied path.
    name = name.removeprefix("./")
    if (not name or len(name) > 1024 or "\\" in name or ":" in name or "%" in name
            or any(ord(c) < 32 for c in name) or {"", ".", ".."}.intersection(name.split("/"))):
        raise APIError("Unsafe L1C package path.")
    return name.casefold()


def _walk(root):
    # Stream the listing so an oversized directory is stopped at the entry cap.
    pending = [root]
    while pending:
        with os.scandir(pending.pop()) as paths:
            for entry in paths:
                yield Path(entry.path)
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)


def _inventory(source, budget):
    """Bound local input before hashing. Keep stat data in memory for race checks."""
    files = {}
    directory = source.is_dir()
    if source.is_symlink():
        raise APIError("L1C package links are not accepted.")
    for n, path in enumerate(_walk(source) if directory else [source], 1):
        info = path.lstat()
        if n > _MAX_ENTRIES or not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
            raise APIError("Unsafe or excessive L1C directory entries.")
        if stat.S_ISDIR(info.st_mode):
            continue
        name = path.relative_to(source).as_posix() if directory else ""
        if directory:
            _member_name(name)
        budget -= info.st_size
        if budget < 0 or (directory and info.st_size > 1024**3):
            raise APIError("Local L1C package exceeds the size budget.")
        files[name] = (info.st_size, info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns)
    return files


def _source_digest(source, inventory):
    """Hash exact ZIP bytes, or a deterministic sequence of relative names, sizes and bytes."""
    digest = sha256()
    if "" not in inventory:
        digest.update(b"spotlite.l1c.directory.v1\0")
    for name, (remaining, *_) in sorted(inventory.items()):
        if name:
            encoded = os.fsencode(name)
            digest.update(len(encoded).to_bytes(4, "big") + encoded + remaining.to_bytes(8, "big"))
        with (source / name).open("rb") as stream:
            while remaining:
                block = stream.read(min(remaining, _BLOCK))
                if not block:
                    raise APIError("Local L1C package changed during verification.")
                digest.update(block)
                remaining -= len(block)
            if stream.read(1):
                raise APIError("Local L1C package changed during verification.")
    return digest.hexdigest()


class _ZipReader(io.BufferedReader):
    """Bound the ZIP central directory allocation before zipfile parses it."""
    def read(self, size=-1):
        if size > _MAX_METADATA or (size < 0 and os.fstat(self.fileno()).st_size - self.tell() > _MAX_METADATA):
            raise APIError("Excessive L1C ZIP metadata.")
        return super().read(size)


@contextmanager
def _members(source, budget):
    """Index read-only streams. Never extractall, follow links, or open nested ZIPs."""
    entries = {}
    total = metadata_bytes = 0

    def add(name, size, opener):
        nonlocal total, metadata_bytes
        key = _member_name(name)
        if key in entries:
            raise APIError("Ambiguous L1C package filename.")
        total += size
        if total > budget or size > 1024**3:
            raise APIError("L1C package exceeds the unpacked size budget.")
        if key.endswith((".json", ".geojson", ".txt")):
            metadata_bytes += size
            if size > _MAX_METADATA or metadata_bytes > 64 * 1024**2:
                raise APIError("Excessive L1C metadata.")
        entries[key] = (size, opener)

    if source.is_symlink():
        raise APIError("L1C package links are not accepted.")
    if source.is_dir():
        for name, (size, *_) in _inventory(source, budget).items():
            add(name, size, partial((source / name).open, "rb"))
        yield entries, total
    else:
        if not source.is_file() or source.stat().st_size > budget:
            raise APIError("Expected an L1C ZIP file within the size budget.")
        with _ZipReader(io.FileIO(source)) as handle, ZipFile(handle) as archive:
            if len(archive.infolist()) > _MAX_ENTRIES:
                raise APIError("Excessive L1C ZIP entries.")
            for info in archive.infolist():
                mode = stat.S_IFMT(info.external_attr >> 16)
                if (info.orig_filename != info.filename or info.flag_bits & 1
                        or info.compress_type not in (ZIP_STORED, ZIP_DEFLATED)
                        or mode not in (0, stat.S_IFDIR if info.is_dir() else stat.S_IFREG)):
                    raise APIError("Unsupported or unsafe L1C ZIP entry.")
                if info.is_dir() and info.filename != "./":
                    _member_name(info.filename[:-1])
                elif not info.is_dir():
                    add(info.filename, info.file_size, partial(archive.open, info))
            yield entries, total


def _read(entry, expected=None):
    size, opener = entry
    with opener() as stream:
        data = stream.read(_MAX_METADATA + 1)
    if size != len(data) or (expected is not None and sha256(data).hexdigest() != expected):
        raise APIError("L1C metadata integrity check failed.")
    return data


def _checksums(entries):
    """Use provider sha256sum manifests when present. This is not signature validation."""
    manifests = [k for k in entries if k.endswith("_manifest.txt")]
    if not manifests:
        return {}
    if len(manifests) != 1:
        raise APIError("Ambiguous L1C checksum manifests.")
    checksums = {}
    for line in _read(entries[manifests[0]]).decode("utf-8").splitlines():
        m = re.fullmatch(r"([0-9a-fA-F]{64})\s+\*?(.+)", line)
        if not m:
            raise APIError("Malformed L1C checksum manifest.")
        name = _member_name(m[2])
        if name not in entries:
            # The ZIP may enclose all files and the manifest in a scene folder.
            folder, _, _ = manifests[0].rpartition("/")
            name = folder + "/" + name
        if name in checksums or name not in entries:
            raise APIError("Missing or duplicate L1C manifest member.")
        checksums[name] = m[1].lower()
    if not checksums:
        raise APIError("Empty L1C checksum manifest.")
    return checksums


def _items(entries, checksums, outcome):
    seen = {}
    for name, entry in entries.items():
        if not name.endswith((".json", ".geojson")):
            continue
        doc = json.loads(_read(entry, checksums.get(name)))
        scene = isinstance(doc, dict) and doc.get("type") == "FeatureCollection"
        rows = doc.get("features") if scene else [doc]
        if not isinstance(rows, list):
            raise APIError("Invalid L1C metadata collection.")
        for row in rows:
            if (not isinstance(row, dict) or row.get("type") in ("Catalog", "Collection")
                    or not isinstance(row.get("assets"), dict) or "analytic" not in row["assets"]):
                continue
            if checksums and name not in checksums:
                raise APIError("L1C manifest omits STAC metadata.")
            item = Item.parse(row, "l1c", outcome)
            # Some scene summaries also list the individual anchor features.
            # Only collapse exact repeats between the two representations.
            fingerprint = sha256(json.dumps(row, sort_keys=True).encode()).digest()
            if item.id in seen:
                previous, was_scene = seen[item.id]
                if was_scene is None or was_scene == scene or previous != fingerprint:
                    raise APIError("Ambiguous L1C STAC records for the same frame.")
                seen[item.id] = (fingerprint, None)
                continue
            seen[item.id] = (fingerprint, scene)
            yield item, row["properties"]


def _asset_name(item, kind):
    asset = item._assets.get(kind)
    href = asset.get("href") if isinstance(asset, dict) else None
    if not isinstance(href, str) or not href:
        raise APIError("Missing L1C asset reference.")
    parts = urlsplit(href)
    if parts.hostname == "api.satellogic.com":
        locations = parse_qs(parts.query, max_num_fields=64).get("s")
        if locations:
            parts = urlsplit(locations[0])
    # References in offline STAC are never fetched, including signed URLs.
    return _member_name(unquote(parts.path).lstrip("/")).split("/")[-1]


def _pair(item, entries):
    analytic = _asset_name(item, "analytic")
    match = re.fullmatch(r"(.+)_analytic\.tiff?", analytic)
    if not match:
        raise APIError("Expected an L1C analytic GeoTIFF.")
    base = match[1]
    stem, separator, _ = item.id.casefold().partition("_l1c_ms_")
    if separator and base != stem + "_l1c_ms":
        raise APIError("L1C analytic frame does not match its STAC ID.")
    names = {"analytic": analytic}
    for kind, suffixes in (("rpc", ("_analytic_rpc.txt",)),
                           ("cloud", ("_cloud.tif", "_cloud.tiff", "_cloud_mask.tif", "_cloud_mask.tiff"))):
        candidates = {base + suffix for suffix in suffixes}
        if kind in item._assets:
            name = _asset_name(item, kind)
            if name not in candidates:
                raise APIError("L1C sidecar does not match the analytic frame.")
            names[kind] = name
        else:
            matches = candidates & entries.keys()
            if len(matches) > 1:
                raise APIError("Ambiguous L1C sidecars.")
            if matches:
                names[kind] = matches.pop()
    if set(names.values()) - entries.keys() or len(set(names.values())) != len(names):
        raise APIError("Missing or ambiguous L1C image, RPC or cloud asset.")
    return {kind: entries[name] for kind, name in names.items()}


def _copy(entry, path, expected):
    size, opener = entry
    digest = sha256()
    with opener() as source, path.open("xb") as output:
        os.chmod(path, 0o600)
        for block in iter(lambda: source.read(_BLOCK), b""):
            size -= len(block)
            if size < 0:
                raise APIError("L1C member exceeds declared size.")
            digest.update(block)
            output.write(block)
    if size or (expected is not None and digest.hexdigest() != expected):
        raise APIError("L1C asset integrity check failed.")
    return digest.hexdigest()


def _band_order(item, properties):
    asset = item._assets["analytic"]
    bands = asset.get("bands") or asset.get("eo:bands") or properties.get("eo:bands")
    if isinstance(bands, list) and all(isinstance(b, dict) for b in bands):
        names = tuple(b.get("common_name", b.get("eo:common_name")) for b in bands)
        if names == ("red", "green", "blue", "nir"):
            return "RGBN"
        if names == ("blue", "green", "red", "nir"):
            return "BGRN"
    # The Satl L1C changelog specifies BGRN starting with processor v1.5.0.
    version = re.fullmatch(r"v?(\d{1,3})[._](\d{1,3})[._]\d{1,3}", str(properties.get("satl:product_version")))
    if version and (int(version[1]), int(version[2])) >= (1, 5):
        return "BGRN"
    return None


def _write_json(path, document):
    data = json.dumps(document, allow_nan=False, sort_keys=True).encode()
    with path.open("xb") as output:
        os.chmod(path, 0o600)
        output.write(data)
    return sha256(data).hexdigest()


def _frame(directory, item, band_order):
    from ..imagery.io import local_tiff
    from ..imagery.ortho import read_rpc
    import rasterio

    frame = L1CFrame(item.id, item.outcome_id, item.datetime, directory / _FILES["analytic"],
                     directory / _FILES["rpc"] if "rpc" in item._assets else None,
                     directory / "item.json", directory / _FILES["cloud"] if "cloud" in item._assets else None,
                     band_order)
    read_rpc(frame.analytic, frame.rpc)
    if frame.cloud:
        try:
            with (rasterio.Env(GDAL_PAM_ENABLED="NO", GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR"),
                  rasterio.open(frame.analytic, driver="GTiff") as image,
                  rasterio.open(local_tiff(frame.cloud), driver="GTiff") as mask):
                if mask.dtypes != ("uint8",) or mask.shape != image.shape:
                    raise APIError("L1C cloud mask must match its analytic frame.")
        except rasterio.errors.RasterioError:
            raise APIError("Unreadable L1C cloud mask.") from None
    return frame


def _align_cloud(folder, asset, remaining):
    """Handle a short right edge only when sensor coordinates coincide exactly."""
    from ..imagery.ortho import _FRAME_PIXELS, _bound_blocks, _parse_rpc
    import numpy as np
    import rasterio
    from rasterio.windows import Window

    path = folder / _FILES["cloud"]
    temp = folder / "aligned-cloud.tif"
    try:
        with (rasterio.Env(GDAL_PAM_ENABLED="NO", GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
                           GDAL_CACHEMAX=64 << 20),
              rasterio.open(folder / _FILES["analytic"], driver="GTiff") as image,
              rasterio.open(path, driver="GTiff") as mask):
            if mask.shape == image.shape:
                return 0
            # Real L1C frames can have 9,344 samples but only 9,340 cloud
            # samples. Equal RPCs fix the pixel origin. Do not stretch the mask.
            gap = image.width - mask.width
            tags = image.tags(ns="RPC")
            if (mask.dtypes != ("uint8",) or mask.height != image.height or not 1 <= gap <= 4
                    or image.width > 32768 or image.height > 32768
                    or image.width * image.height > _FRAME_PIXELS
                    or not tags or mask.tags(ns="RPC") != tags):
                raise APIError("L1C cloud mask must match its analytic frame.")
            rpc = _parse_rpc(tags)
            _bound_blocks(mask)
            with rasterio.open(temp, "w", driver="GTiff", count=1, dtype="uint8",
                               width=image.width, height=image.height, nodata=0, rpcs=rpc,
                               tiled=True, blockxsize=512, blockysize=512, compress="deflate") as out:
                os.chmod(temp, 0o600)
                for _, win in out.block_windows(1):
                    values = np.zeros((int(win.height), int(win.width)), dtype="uint8")
                    width = min(int(win.width), mask.width - int(win.col_off))
                    if width > 0:
                        source = Window(win.col_off, win.row_off, width, win.height)
                        values[:, :width] = mask.read(1, window=source, masked=True).filled(0)
                    out.write(values, 1, window=win)
        growth = max(0, temp.stat().st_size - path.stat().st_size)
        if growth > remaining:
            raise APIError("Aligned L1C mask exceeds the unpacked size budget.")
        with temp.open("rb") as stream:
            digest = file_digest(stream, "sha256").hexdigest()
        asset.update({"spotlite:source_checksum": asset["file:checksum"],
                      "spotlite:unknown_right_columns": gap, "file:checksum": "1220" + digest})
        temp.replace(path)
        return growth
    except rasterio.errors.RasterioError:
        raise APIError("Unreadable L1C cloud mask.") from None
    finally:
        temp.unlink(missing_ok=True)


def _unpack(source, product, outcome, budget, digests, item_ids):
    with _members(source, budget) as (entries, size):
        if size > shutil.disk_usage(product).free:
            raise APIError("Insufficient disk space to unpack L1C delivery.")
        checksums = _checksums(entries)
        assets_by_name = {}
        for path in entries:
            if path.endswith((".tif", ".tiff", "_analytic_rpc.txt")):
                name = path.split("/")[-1]
                if name in assets_by_name:
                    raise APIError("Ambiguous L1C imagery or RPC filename.")
                assets_by_name[name] = path
        consumed = set()
        for item, props in _items(entries, checksums, outcome):
            names = _pair(item, assets_by_name)
            if item.id in item_ids or names["analytic"] in consumed or len(item_ids) >= _MAX_FRAMES:
                raise APIError("Duplicate or excessive L1C frames.")
            item_ids.add(item.id)
            consumed.add(names["analytic"])
            folder = product / f"frame-{len(digests):03}"
            folder.mkdir(mode=0o700)
            assets = {}
            for kind, name in names.items():
                if checksums and name not in checksums:
                    raise APIError("L1C manifest omits a required asset.")
                digest = _copy(entries[name], folder / _FILES[kind], checksums.get(name))
                assets[kind] = {"href": _FILES[kind], "file:checksum": "1220" + digest}
            if "cloud" in assets:
                size += _align_cloud(folder, assets["cloud"], budget - size)
            # Rebuild a local STAC item from validated public fields only. Signed
            # provider URLs, links and arbitrary package metadata are never saved.
            properties = {"satl:outcome_id": outcome, "datetime": item.datetime,
                          "spotlite:band_order": _band_order(item, props)}
            if item.cloud_cover is not None:
                properties["eo:cloud_cover"] = item.cloud_cover
            if item.gsd is not None:
                properties["gsd"] = item.gsd
            local = {"type": "Feature", "stac_version": "1.0.0", "collection": "l1c",
                     "id": item.id, "geometry": item.geometry, "properties": properties,
                     "links": [], "assets": assets}
            if item.bbox:
                local["bbox"] = item.bbox
            digests.append(_write_json(folder / "item.json", local))
        if not consumed or any(re.search(r"_analytic\.tiff?$", n) and n not in consumed for n in entries):
            raise APIError("Every L1C analytic frame requires matching STAC metadata.")
        return size


@contextmanager
def _safe_errors():
    try:
        yield
    except (OSError, ValueError, TypeError, OverflowError, EOFError, RuntimeError,
            BadZipFile, zlib.error, KeyError):
        raise APIError("Invalid or unreadable L1C package or staging directory.") from None


def _local_json(path, expected=None):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > _MAX_METADATA:
        raise APIError("Invalid local L1C metadata.")
    data = _read((path.stat().st_size, partial(path.open, "rb")), expected)
    doc = json.loads(data)
    if not isinstance(doc, dict):
        raise APIError("Malformed local L1C metadata.")
    return doc


def load_staged(destination, outcome_id, *, order_id=None) -> list[L1CFrame]:
    """Verify a published strip's identity, SHA-256 integrity and RPCs without network access."""
    outcome_id = identifier(outcome_id)
    root = Path(destination)
    with _safe_errors():
        if root.is_symlink() or not root.is_dir():
            raise APIError("Expected a local L1C staging directory.")
        index = _local_json(root / "delivery.json")
        digests = index.get("frames")
        if (index.get("version") != 1 or index.get("outcome_id") != outcome_id
                or (order_id is not None and index.get("order_id") != identifier(order_id))
                or not isinstance(digests, list) or not 1 <= len(digests) <= _MAX_FRAMES):
            raise APIError("Staged L1C delivery does not match this selection.")
        frames = []
        for n, digest in enumerate(digests):
            folder = root / f"frame-{n:03}"
            if folder.is_symlink() or not isinstance(digest, str):
                raise APIError("Invalid L1C frame metadata.")
            row = _local_json(folder / "item.json", digest)
            item = Item.parse(row, "l1c", outcome_id)
            band_order = row["properties"].get("spotlite:band_order")
            if ("analytic" not in item._assets or item._assets.keys() - _FILES.keys()
                    or band_order not in ("BGRN", "RGBN", None)
                    or any(f.item_id == item.id for f in frames)):
                raise APIError("Invalid staged L1C asset inventory.")
            for kind, filename in _FILES.items():
                path = folder / filename
                if kind not in item._assets:
                    if path.exists() or path.is_symlink():
                        raise APIError("Unexpected local L1C sidecar.")
                    continue
                asset = item._assets[kind]
                if (not isinstance(asset, dict) or asset.get("href") != filename or path.is_symlink()
                        or not path.is_file() or path.stat().st_size > 1024**3):
                    raise APIError("Missing or unsafe local L1C asset.")
                with path.open("rb") as stream:
                    if asset.get("file:checksum") != "1220" + file_digest(stream, "sha256").hexdigest():
                        raise APIError("Staged L1C asset integrity check failed.")
            frames.append(_frame(folder, item, band_order))
        return sorted(frames, key=lambda f: (f.datetime, f.item_id))


def _check_budget(max_bytes):
    if type(max_bytes) is not int or not 1 <= max_bytes <= _MAX_BYTES:
        raise ValueError("max_bytes must be between 1 byte and 8 GiB.")


def _stage(outcome, destination, max_bytes, *, source=None, client=None, order=None, contract=None):
    dest = Path(destination)
    if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
        raise APIError("Choose a dedicated L1C staging directory.")
    existing = dest.exists() and any(dest.iterdir())
    index = {"version": 1, "order_id": order, "outcome_id": outcome}
    if source is not None:
        if source.is_dir() and dest.resolve().is_relative_to(source.resolve()):
            raise APIError("Place the staged directory outside its source package.")
        inventory = _inventory(source, max_bytes)
        index["source_sha256"] = _source_digest(source, inventory)
        if existing:
            prior = _local_json(dest / "delivery.json")
            if prior.get("source_sha256") != index["source_sha256"]:
                raise APIError("Local L1C package changed or its original fingerprint is unavailable. "
                               "Use a new staging directory.")
    if existing:
        frames = load_staged(dest, outcome, order_id=order)
        if source is not None and inventory != _inventory(source, max_bytes):
            raise APIError("Local L1C package changed during verification.")
        return frames
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    transfer_left = unpack_left = max_bytes
    digests, item_ids = [], set()
    with TemporaryDirectory(dir=dest.parent, prefix=".l1c-") as tmp:
        product = Path(tmp) / "product"
        product.mkdir(mode=0o700)
        packages = _deliveries(client, order, outcome, contract) if client is not None else [None]
        for url in packages:
            package = source
            if url:
                package = Path(tmp) / "delivery.zip"
                transfer_left -= _download(client._transport, url, contract, package,
                                           min(transfer_left, shutil.disk_usage(tmp).free))
            unpack_left -= _unpack(package, product, outcome, unpack_left, digests, item_ids)
            if url:
                package.unlink()
        _write_json(product / "delivery.json", {**index, "frames": digests})
        frames = load_staged(product, outcome, order_id=order)
        if source is not None and inventory != _inventory(source, max_bytes):
            raise APIError("Local L1C package changed during staging.")
        # Same-filesystem directory rename publishes the full set in one operation.
        # A concurrent writer's non-empty directory cannot be replaced by rename.
        product.rename(dest)
        return [L1CFrame(f.item_id, outcome, f.datetime, dest / f.analytic.relative_to(product),
                         dest / f.rpc.relative_to(product) if f.rpc else None,
                         dest / f.metadata.relative_to(product),
                         dest / f.cloud.relative_to(product) if f.cloud else None,
                         f.band_order) for f in frames]


def stage_order(client, order_id, outcome_id, destination, *, contract=None, max_bytes=_MAX_BYTES) -> list[L1CFrame]:
    """Download a complete order once. Poll separately and retry on DeliveryPending."""
    _check_budget(max_bytes)
    with _safe_errors():
        return _stage(identifier(outcome_id), destination, max_bytes, client=client,
                      order=identifier(order_id), contract=contract)


def stage_local(source, outcome_id, destination, *, max_bytes=_MAX_BYTES) -> list[L1CFrame]:
    """Import a provider ZIP or expanded package directory, without using the API."""
    _check_budget(max_bytes)
    with _safe_errors():
        return _stage(identifier(outcome_id), destination, max_bytes, source=Path(source))
