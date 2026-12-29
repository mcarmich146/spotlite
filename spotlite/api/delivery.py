"""Bounded delivery, private URLs, atomic per-selection staging."""
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import os
import re
import shutil
import tempfile
from urllib.parse import quote, urlsplit, urljoin, unquote
import requests
from .catalog import identifier, Item
from .transport import API
from ..errors import APIError, TransportError

_TILE_MAX = 1024**3
_STORAGE_SUFFIXES = (".amazonaws.com", ".cloudfront.net", ".satellogic.com")
_S3 = re.compile(r"s3://satellogic-production-eo-backend-(?:catalog|package)/(?:[A-Za-z0-9_.:+~-]+/)*[A-Za-z0-9_.:+~-]+\.(?i:tiff?)\Z")
_ASSET_PATH = re.compile(r"/(?:v2/)?(?:assets|archive)/(?:[A-Za-z0-9_.:+~%-]+/)*[A-Za-z0-9_.:+~%-]+/?\Z")


def _asset(item):
    for key in ("visual", "true_color", "TCI", "tci", "image", "analytic"):
        asset = item._assets.get(key)
        if isinstance(asset, dict) and isinstance(asset.get("href"), str) and asset["href"] and asset.get("type") not in ("image/png", "image/jpeg"):
            href = asset["href"]
            if _S3.fullmatch(href) and not {".", ".."}.intersection(href.split("/")):
                return API + "/assets/" + "/".join(quote(identifier(p), safe="") for p in (item.collection, item.id, key)) + "?s=" + quote(href, safe="/")
            if href.startswith(("/assets/", "/archive/", "/v2/archive/")):
                return API + href
            if href.startswith("http://api.satellogic.com/"):
                return "https:" + href[5:]
            return href
    raise APIError("No raster delivery asset is available.")


def _validated(url):
    try:
        p = urlsplit(url)
        host = p.hostname or ""
        decoded = unquote(p.path)
        if (p.scheme != "https" or p.username is not None or p.password is not None
                or p.port not in (None, 443) or p.fragment or "\\" in url or "\\" in decoded
                or any(ord(c) < 32 for c in url) or {".", ".."}.intersection(decoded.split("/"))
                or not re.fullmatch(r"[a-z0-9.-]+", host)
                or not host.endswith(_STORAGE_SUFFIXES)):
            raise ValueError()
        if host == "api.satellogic.com" and not _ASSET_PATH.fullmatch(p.path):
            raise ValueError()
        if host == "auth.platform.satellogic.com":
            raise ValueError()
        return host
    except (ValueError, TypeError):
        raise APIError("Unapproved imagery delivery location.") from None


@contextmanager
def _open(transport, url, contract, *, byte_range=None):
    for _ in range(6):
        host = _validated(url)
        headers = transport.headers(contract) if host == "api.satellogic.com" else {}
        if byte_range is not None:
            if (not isinstance(byte_range,tuple) or len(byte_range)!=2 or any(type(v) is not int or v<0 for v in byte_range) or byte_range[0]>byte_range[1]):
                raise APIError("Invalid byte range.")
            headers={**headers,"Range":f"bytes={byte_range[0]}-{byte_range[1]}","Accept-Encoding":"identity"}
        # A fresh asset session prevents API cookies, netrc, proxies and session
        # default headers from being propagated to storage.
        # Tests inject a transport session; its API-only auth is always explicit.
        session = requests.Session()
        session.trust_env = False
        try:
            with session.get(url, headers=headers, stream=True, timeout=(10, 90), allow_redirects=False) as response:
                if response.status_code in (301, 302, 303, 307, 308):
                    if not response.headers.get("Location"):
                        raise APIError("Invalid imagery redirect.")
                    url = urljoin(url, response.headers["Location"])
                    continue
                yield response
                return
        except requests.RequestException:
            raise TransportError("Imagery transfer failed.") from None
        finally:
            session.close()
    raise APIError("Imagery delivery exceeded redirect limit.")


def _save(transport, url, path, remaining, contract):
    limit = min(_TILE_MAX, remaining)
    if limit <= 0:
        raise APIError("Transfer budget exhausted.")
    with _open(transport, url, contract) as response:
        if response.status_code != 200:
            raise APIError("Imagery delivery failed.", response.status_code)
        size = response.headers.get("Content-Length")
        if size and (not size.isdigit() or int(size) > limit):
            raise APIError("Imagery exceeds transfer budget.")
        total = 0
        with path.open("xb") as output:
            os.chmod(path, 0o600)
            for block in response.iter_content(1024**2):
                total += len(block)
                if total > limit:
                    raise APIError("Imagery exceeds transfer budget.")
                output.write(block)
        if not total or size and not response.headers.get("Content-Encoding") and total != int(size):
            raise APIError("Imagery download is incomplete.")
    with path.open("rb") as f:
        if f.read(4) not in (b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+"):
            raise APIError("Delivery was not a TIFF.")
    return total


def resolve_delivery(transport, item, contract=None):
    """Resolve only a catalogued item verified by the caller, never arbitrary URLs."""
    try:
        url=_asset(item)
        _validated(url)
        return url
    except APIError:
        result=transport.api_json("POST","/archive/stac/search",contract=contract,
                                  json={"collections":[item.collection],"ids":[item.id],"limit":1})
        rows=result.get("features",[]) if isinstance(result,dict) else []
        if len(rows)!=1:raise APIError("Unable to resolve exact delivery item.")
        verified=Item.parse(rows[0],item.collection,item.outcome_id)
        if verified.id!=item.id:raise APIError("Delivery lookup returned a different item.")
        url=_asset(verified)
        _validated(url)
        return url


def download_selection(transport, items, directory: Path, *, contract, max_bytes):
    if type(max_bytes) is not int or not 1 <= max_bytes <= 8*1024**3:
        raise ValueError("max_bytes must be between 1 byte and 8 GiB.")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    remaining = min(max_bytes, shutil.disk_usage(directory).free)
    names = [sha256((item.collection+"\0"+item.id).encode()).hexdigest()+".tif" for item in items]
    if any((directory / name).exists() or (directory / name).is_symlink() for name in names):
        raise APIError("A selected output already exists; use a new directory.")
    with tempfile.TemporaryDirectory(dir=directory, prefix=".spotlite-") as temp:
        stage = Path(temp)
        for item, name in zip(items, names):
            path = stage / name
            url = resolve_delivery(transport,item,contract)
            remaining -= _save(transport, url, path, remaining, contract)
        published = []
        try:
            for name in names:
                # Link fails instead of replacing a pre-existing file.
                os.link(stage / name, directory / name)
                published.append(directory / name)
        except OSError:
            for path in published:
                path.unlink(missing_ok=True)
            raise APIError("Could not publish selected assets without overwriting files.") from None
    return published
