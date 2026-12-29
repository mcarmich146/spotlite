"""Offline tests with small real TIFFs and provider-style package layouts."""
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
import warnings
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

import numpy as np
import rasterio
from rasterio.io import MemoryFile
from rasterio.rpc import RPC

from spotlite import Settings, SatellogicClient
from spotlite.api import l1c_delivery
from spotlite.api.l1c_delivery import DeliveryPending, load_staged, stage_local, stage_order
from spotlite.errors import APIError, ImageryError

ORDER = "004211"
OUTCOME = "ffbabb4f-3a97-45ec-bca3-0e4d56608c1c"
PREFIX = "20250930_025801_143_SN45_L1C_MS"
URL = ("https://api.satellogic.com/assets/deliverables/test_scene/delivery?"
       "s=s3%3A//satellogic-production-eo-backend-package/l1c/" + OUTCOME + "/scene.zip")
SETTINGS = Settings(auth_mode="key_secret", key_id="fake", key_secret="fake", contract_id="contract")
DEN = [1] + [0]*19
RPC_MODEL = RPC(height_off=100, height_scale=200, lat_off=33, lat_scale=.0002,
                line_den_coeff=DEN, line_num_coeff=[0, 0, -1] + [0]*17,
                line_off=15.5, line_scale=16, long_off=-118, long_scale=.0002,
                samp_den_coeff=DEN, samp_num_coeff=[0, 1] + [0]*18,
                samp_off=15.5, samp_scale=16)


def raster(*, cloud=False, embedded=True, width=32, pixels=None, rpc=None):
    with MemoryFile() as mem, warnings.catch_warnings():
        warnings.simplefilter("ignore", rasterio.errors.NotGeoreferencedWarning)
        with mem.open(driver="GTiff", width=width, height=32, count=1 if cloud else 4,
                      dtype="uint8" if cloud else "uint16", nodata=0) as ds:
            ds.write(np.ones((ds.count, ds.height, ds.width), dtype=ds.dtypes[0]) if pixels is None else pixels)
            if embedded:
                ds.update_tags(ns="RPC", **(rpc or RPC_MODEL).to_gdal())
        return mem.read()


def package(prefix=PREFIX, *, outcome=OUTCOME, collection="l1c", embedded=True, sidecar=True):
    """Synthetic anchor using the published 20250930 SN45 L1C STAC item name."""
    name = prefix + "_2_0_0_" + outcome
    analytic = prefix + "_analytic.tif"
    cloud = prefix + "_cloud.tif"
    assets = {"analytic": {"href": f"https://bucket.s3.amazonaws.com/{analytic}?signature=private"},
              "cloud": {"href": "./rasters/" + cloud}}
    files = {"rasters/" + analytic: raster(embedded=embedded), "rasters/" + cloud: raster(cloud=True)}
    if sidecar:
        rpc = prefix + "_analytic_rpc.txt"
        files[rpc] = "\n".join(f"{k}: {v}" for k, v in RPC_MODEL.to_gdal().items()).encode()
        assets["rpc"] = {"href": rpc}
    metadata = {"id": name, "type": "Feature", "collection": collection, "stac_version": "1.0.0",
                "properties": {"satl:outcome_id": outcome, "datetime": "2025-09-30T02:58:01.143Z",
                               "satl:product_version": "2.0.0", "gsd": .75, "eo:cloud_cover": 0,
                               "private": "must-not-persist"},
                "geometry": None, "assets": assets, "links": [{"href": URL}]}
    files[name + ".geojson"] = json.dumps(metadata).encode()
    files[prefix + "_toa_factors.json"] = b'{"scale": 10000}'
    return files


def zipped(files):
    data = BytesIO()
    with ZipFile(data, "w", compression=ZIP_DEFLATED) as archive:
        for name, value in files.items():
            archive.writestr(name, value)
    return data.getvalue()


def row(**changes):
    return {"order": ORDER, "contract": "contract", "activity_outcome_id": OUTCOME,
            "processing_level": "L1C", "status": "DELIVERED", "deliverable_id": "deliv.sample",
            "assets": {"delivery": {"href": URL, "type": "application/zip"}}, **changes}


class Response:
    def __init__(self, data, status=200, **headers):
        self.status_code = status
        self.data = data if isinstance(data, bytes) else json.dumps(data).encode()
        self.headers = {"Content-Length": str(len(self.data)), **headers}

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def iter_content(self, size):
        for i in range(0, len(self.data), size):
            yield self.data[i:i+size]


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root / "delivery.zip"
        self.dest = self.root / "product"
        self.http = Mock()
        self.client = SatellogicClient(SETTINGS, session=self.http)
        self.addCleanup(self.client.close)

    def stage(self, files, **kwargs):
        self.source.write_bytes(zipped(files))
        return stage_local(self.source, OUTCOME, self.dest, **kwargs)

    @patch("spotlite.api.delivery.requests.Session")
    def test_order_zip_redirect_no_storage_credentials_and_no_repeat_download(self, session):
        self.http.request.return_value = Response({"count": 1, "results": [row()], "next": None})
        redirect = "https://bucket.s3.amazonaws.com/blob.zip?signature=private"
        session.return_value.get.side_effect = [Response(b"", 302, Location=redirect),
                                                Response(zipped(package()))]
        frames = stage_order(self.client, ORDER, OUTCOME, self.dest)
        self.assertEqual(len(frames), 1)
        frame = frames[0]
        self.assertEqual(frame.outcome_id, OUTCOME)
        self.assertEqual(frame.band_order, "BGRN")
        self.assertTrue(all(p.is_file() for p in (frame.analytic, frame.rpc, frame.metadata, frame.cloud)))
        self.assertEqual(frame.analytic.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.http.request.call_args.args,
                         ("GET", f"https://api.satellogic.com/v2/orders/{ORDER}/deliverables"))
        self.assertEqual(self.http.request.call_args.kwargs["params"]["activity_outcome_id"], OUTCOME)
        provider, storage = session.return_value.get.call_args_list
        self.assertIn("authorizationToken", provider.kwargs["headers"])
        self.assertEqual(storage.kwargs["headers"], {})
        self.assertFalse(session.return_value.trust_env)
        self.assertNotIn("private", frame.metadata.read_text())
        self.assertNotIn("https:", frame.metadata.read_text())
        self.assertNotIn("source_sha256", json.loads((self.dest / "delivery.json").read_text()))
        self.assertEqual(stage_order(self.client, ORDER, OUTCOME, self.dest), frames)
        self.assertEqual(self.http.request.call_count, 1)
        with self.assertRaises(APIError):
            stage_order(self.client, "another", OUTCOME, self.dest)
        self.assertEqual(self.http.request.call_count, 1)

    @patch("spotlite.api.delivery.requests.Session")
    def test_pending_partial_or_failed_and_wrong_identity_never_download(self, session):
        for rows, error in [
            ([], DeliveryPending), ([row(status="PROCESSING")], DeliveryPending),
            ([row(status="NOT_DELIVERED")], APIError), ([row(order="wrong")], APIError),
            ([row(contract="another")], APIError), ([row(activity_outcome_id="wrong")], APIError),
            ([row(processing_level="L1B")], APIError), ([row(assets={})], APIError),
            ([row(assets={"delivery": {"href": "https://outside.invalid/a?secret"}})], APIError),
        ]:
            self.http.request.return_value = Response({"results": rows})
            with self.assertRaises(error) as ctx:
                stage_order(self.client, ORDER, OUTCOME, self.dest)
            self.assertNotIn("secret", str(ctx.exception))
        self.http.request.side_effect = [
            Response({"results": [row()], "next": f"/v2/orders/{ORDER}/deliverables?offset=1"}),
            Response({"results": [row(deliverable_id="deliv.2", status="PROCESSING")]})]
        with self.assertRaises(DeliveryPending):
            stage_order(self.client, ORDER, OUTCOME, self.dest)
        session.assert_not_called()
        self.assertEqual(list(self.root.iterdir()), [])

    @patch("spotlite.api.delivery.requests.Session")
    def test_no_partial_publication_on_later_zip_failure_or_truncated_download(self, session):
        self.http.request.return_value = Response({"results": [row(), row(deliverable_id="deliv.2")]})
        session.return_value.get.side_effect = [Response(zipped(package())), Response(b"not a zip")]
        with self.assertRaises(APIError):
            stage_order(self.client, ORDER, OUTCOME, self.dest)
        self.assertEqual(list(self.root.iterdir()), [])
        session.return_value.get.side_effect = [Response(b"incomplete", **{"Content-Length": "2345"})]
        with self.assertRaisesRegex(APIError, "incomplete"):
            stage_order(self.client, ORDER, OUTCOME, self.dest)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_multiple_anchor_frames_and_checksum_manifest(self):
        files = {**package(sidecar=False), **package(prefix=PREFIX.replace("143", "271"), embedded=False)}
        files["scene_manifest.txt"] = "".join(
            f"{sha256(data).hexdigest()}  ./{name}\n" for name, data in files.items()).encode()
        with warnings.catch_warnings():
            # A sidecar-only RPC is deliberately invisible to GDAL's automatic scan.
            warnings.simplefilter("ignore", rasterio.errors.NotGeoreferencedWarning)
            frames = self.stage(files)
            self.assertEqual(load_staged(self.dest, OUTCOME), frames)
        self.assertEqual(len(frames), 2)
        self.assertIsNone(frames[0].rpc)
        self.assertIsNotNone(frames[1].rpc)
        frames[1].analytic.write_bytes(b"tampered")
        with self.assertRaisesRegex(APIError, "integrity"):
            load_staged(self.dest, OUTCOME)

    @patch("spotlite.api.delivery.requests.Session")
    def test_stac_feature_collection_api_href_and_explicit_band_metadata(self, session):
        files = package()
        name = next(n for n in files if n.endswith(".geojson"))
        feature = json.loads(files.pop(name))
        feature["assets"]["analytic"] = {
            "href": "https://api.satellogic.com/assets/l1c/frame/analytic?s=s3%3A//catalog/" +
                    PREFIX + "_analytic.tif",
            "eo:bands": [{"common_name": band} for band in ("red", "green", "blue", "nir")],
        }
        files["scene.geojson"] = json.dumps({"type": "FeatureCollection", "features": [feature]}).encode()
        frame, = self.stage(files)
        self.assertEqual(frame.band_order, "RGBN")
        session.assert_not_called()

    def test_wrong_rpc_and_valid_manifest_with_modified_raster_are_rejected(self):
        files = package()
        name = next(n for n in files if n.endswith(".geojson"))
        feature = json.loads(files[name])
        feature["assets"]["rpc"]["href"] = "different_analytic_rpc.txt"
        files[name] = json.dumps(feature).encode()
        files["different_analytic_rpc.txt"] = files[PREFIX + "_analytic_rpc.txt"]
        with self.assertRaisesRegex(APIError, "sidecar"):
            self.stage(files)
        files = package()
        files["scene_manifest.txt"] = "".join(
            f"{sha256(data).hexdigest()}  {name}\n" for name, data in files.items()).encode()
        files["rasters/" + PREFIX + "_analytic.tif"] += b"corruption"
        with self.assertRaisesRegex(APIError, "integrity"):
            self.stage(files)
        self.assertFalse(self.dest.exists())

    def test_invalid_budgets_and_nonempty_destination_do_not_start_a_transfer(self):
        for limit in (True, 0, -1, 8 * 1024**3 + 1):
            with self.assertRaises(ValueError):
                stage_order(self.client, ORDER, OUTCOME, self.dest, max_bytes=limit)
        self.dest.mkdir()
        marker = self.dest / "keep"
        marker.write_text("original")
        with self.assertRaises(APIError):
            stage_order(self.client, ORDER, OUTCOME, self.dest)
        self.assertEqual(marker.read_text(), "original")
        self.http.request.assert_not_called()

    def test_offline_directory_and_link_rejection(self):
        src = self.root / "expanded"
        for name, value in package().items():
            path = src / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(value)
        link = src / "bad"
        link.symlink_to(src / "rasters")
        with self.assertRaises(APIError):
            stage_local(src, OUTCOME, self.dest)
        link.unlink()
        frame, = stage_local(src, OUTCOME, self.dest)
        self.assertTrue(frame.analytic.is_file())
        frame.rpc.unlink()
        frame.rpc.symlink_to(src / (PREFIX + "_analytic_rpc.txt"))
        with self.assertRaises(APIError):
            load_staged(self.dest, OUTCOME)

    def test_zip_reuse_requires_original_bytes_and_never_stores_source_paths(self):
        self.source.write_bytes(zipped(package()))
        with ZipFile(self.source, "a") as archive:
            archive.comment = b"release-a"
        frames = stage_local(self.source, OUTCOME, self.dest)
        index = (self.dest / "delivery.json").read_text()
        self.assertNotIn(str(self.root), index)
        self.assertNotIn(self.source.name, index)
        self.assertEqual(json.loads(index)["source_sha256"], sha256(self.source.read_bytes()).hexdigest())
        renamed = self.source.rename(self.root / "renamed.zip")
        self.assertEqual(stage_local(renamed, OUTCOME, self.dest), frames)
        with self.assertRaisesRegex(APIError, "budget"):
            stage_local(renamed, OUTCOME, self.dest, max_bytes=10)
        initial = renamed.stat()
        with ZipFile(renamed, "a") as archive:
            archive.comment = b"release-b"
        os.utime(renamed, ns=(initial.st_atime_ns, initial.st_mtime_ns))
        self.assertEqual(initial.st_size, renamed.stat().st_size)
        with self.assertRaisesRegex(APIError, "changed"):
            stage_local(renamed, OUTCOME, self.dest)
        self.assertEqual(load_staged(self.dest, OUTCOME), frames)

    def test_directory_reuse_detects_rename_edit_or_new_file_with_same_outcome(self):
        source = self.root / "unpacked"
        for name, value in package().items():
            path = source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(value)
        frames = stage_local(source, OUTCOME, self.dest)
        source = source.rename(self.root / "moved")
        self.assertEqual(stage_local(source, OUTCOME, self.dest), frames)
        auxiliary = source / (PREFIX + "_toa_factors.json")
        original = auxiliary.read_bytes()
        before = auxiliary.stat()
        auxiliary.write_bytes(original.replace(b"10000", b"20000"))
        os.utime(auxiliary, ns=(before.st_atime_ns, before.st_mtime_ns))
        with self.assertRaisesRegex(APIError, "changed"):
            stage_local(source, OUTCOME, self.dest)
        auxiliary.write_bytes(original)
        self.assertEqual(stage_local(source, OUTCOME, self.dest), frames)
        (source / "rasters").rename(source / "moved-rasters")
        with self.assertRaisesRegex(APIError, "changed"):
            stage_local(source, OUTCOME, self.dest)
        (source / "moved-rasters").rename(source / "rasters")
        (source / "other.txt").write_text("new member")
        with self.assertRaisesRegex(APIError, "changed"):
            stage_local(source, OUTCOME, self.dest)
        self.assertEqual(load_staged(self.dest, OUTCOME), frames)

    def test_legacy_index_can_be_reopened_but_cannot_claim_a_new_import(self):
        frames = self.stage(package())
        index = self.dest / "delivery.json"
        doc = json.loads(index.read_text())
        del doc["source_sha256"]
        index.write_text(json.dumps(doc))
        self.assertEqual(load_staged(self.dest, OUTCOME), frames)
        with self.assertRaisesRegex(APIError, "fingerprint"):
            stage_local(self.source, OUTCOME, self.dest)

    def test_inflight_edit_does_not_publish_a_new_cache(self):
        unpack = l1c_delivery._unpack

        def change_source(*args, **kwargs):
            result = unpack(*args, **kwargs)
            self.source.write_bytes(b"incomplete replacement")
            return result

        with patch.object(l1c_delivery, "_unpack", side_effect=change_source):
            with self.assertRaisesRegex(APIError, "changed"):
                self.stage(package())
        self.assertFalse(self.dest.exists())

    def test_wrapped_scene_metadata_and_repeated_ancillary_names(self):
        files = package()
        item_name = PREFIX + "_2_0_0_" + OUTCOME
        feature = json.loads(files.pop(item_name + ".geojson"))
        files[item_name + ".json"] = json.dumps(feature).encode()
        scene = {"type": "FeatureCollection", "features": [
            feature, {"type": "Feature", "assets": {"thumbnail": {"href": "thumb.png"}}}]}
        files["scene_metadata_stac.geojson"] = json.dumps(scene).encode()
        files["other/notes.json"] = b'{"type":"Catalog"}'
        files["more/notes.json"] = b'{"type":"Collection"}'
        files["scene_manifest.txt"] = "".join(
            f"{sha256(data).hexdigest()}  ./{name}\n" for name, data in files.items()).encode()
        frame, = self.stage({"bundle/" + key: data for key, data in files.items()})
        self.assertEqual(frame.item_id, item_name)
        self.assertIsNotNone(frame.rpc)

    def test_conflicting_scene_or_repeated_rpc_is_ambiguous(self):
        files = package()
        item_name = next(name for name in files if name.endswith(".geojson"))
        feature = json.loads(files[item_name])
        feature["properties"]["gsd"] = .5
        files["scene.json"] = json.dumps({"type": "FeatureCollection", "features": [feature]}).encode()
        with self.assertRaisesRegex(APIError, "Ambiguous"):
            self.stage(files)
        files = package()
        rpc = PREFIX + "_analytic_rpc.txt"
        files["other/" + rpc] = files[rpc]
        with self.assertRaisesRegex(APIError, "Ambiguous"):
            self.stage(files)

    def test_short_cloud_mask_preserves_pixels_and_pads_unknown_columns_on_right(self):
        files = package()
        pixels = np.ones((1, 32, 28), dtype="uint8")
        pixels[0, 3:8, 0:2] = 2
        pixels[0, 17:20, 25:] = 3
        pixels[0, 9, 13] = 0
        files["rasters/" + PREFIX + "_cloud.tif"] = raster(cloud=True, width=28, pixels=pixels)
        files["scene_manifest.txt"] = "".join(
            f"{sha256(data).hexdigest()}  {name}\n" for name, data in files.items()).encode()

        frame, = self.stage(files)
        self.assertEqual(frame.analytic.read_bytes(), files["rasters/" + PREFIX + "_analytic.tif"])
        with rasterio.open(frame.cloud) as mask:
            self.assertEqual(mask.shape, (32, 32))
            self.assertEqual(mask.dtypes, ("uint8",))
            self.assertEqual(mask.nodata, 0)
            np.testing.assert_array_equal(mask.read(1)[:, :28], pixels[0])
            np.testing.assert_array_equal(mask.read(1)[:, 28:], np.zeros((32, 4), dtype="uint8"))
        asset = json.loads(frame.metadata.read_text())["assets"]["cloud"]
        original = files["rasters/" + PREFIX + "_cloud.tif"]
        self.assertEqual(asset["spotlite:source_checksum"], "1220" + sha256(original).hexdigest())
        self.assertEqual(asset["spotlite:unknown_right_columns"], 4)
        self.assertEqual(asset["file:checksum"], "1220" + sha256(frame.cloud.read_bytes()).hexdigest())
        self.assertEqual(load_staged(self.dest, OUTCOME), [frame])
        frame.cloud.write_bytes(raster(cloud=True))
        with self.assertRaisesRegex(APIError, "integrity"):
            load_staged(self.dest, OUTCOME)

    def test_mismatched_cloud_mask_requires_matching_rpc_and_at_most_four_missing_columns(self):
        shifted = RPC.from_gdal({**RPC_MODEL.to_gdal(), "SAMP_OFF": "13.5"})
        for label, options in (
            ("shifted RPC", dict(width=28, rpc=shifted)),
            ("missing RPC", dict(width=28, embedded=False)),
            ("too narrow", dict(width=27)),
            ("too wide", dict(width=33)),
        ):
            with self.subTest(label=label), warnings.catch_warnings():
                if not options.get("embedded", True):
                    warnings.simplefilter("ignore", rasterio.errors.NotGeoreferencedWarning)
                files = package()
                files["rasters/" + PREFIX + "_cloud.tif"] = raster(cloud=True, **options)
                with self.assertRaises((APIError, ImageryError)):
                    self.stage(files)
                self.assertFalse(self.dest.exists())

    def test_same_size_cloud_mask_does_not_require_rpc_or_rewriting(self):
        files = package()
        original = raster(cloud=True, embedded=False)
        files["rasters/" + PREFIX + "_cloud.tif"] = original
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", rasterio.errors.NotGeoreferencedWarning)
            frame, = self.stage(files)
            self.assertEqual(frame.cloud.read_bytes(), original)
            self.assertEqual(load_staged(self.dest, OUTCOME), [frame])

    def test_bad_outcome_collection_sidecar_mask_tiff_and_digest(self):
        for files in (
            package(outcome="other"), package(collection="l1b"),
            {**package(), "rasters/" + PREFIX + "_cloud.tif": raster(cloud=True, width=8)},
            {**package(), "rasters/" + PREFIX + "_analytic.tif": b"not a TIFF"},
            {**package(), PREFIX + "_analytic_rpc.txt": b"LINE_OFF: 2"},
            {**package(), "missing_analytic.tif": b"orphan"},
            {**package(), "scene_manifest.txt": b"0"*64 + b"  " + (PREFIX + "_analytic_rpc.txt").encode()},
        ):
            with self.assertRaises((APIError, ImageryError)):
                self.stage(files)
            self.assertFalse(self.dest.exists())

    def test_zip_slip_links_collisions_and_unpacked_limits(self):
        link = ZipInfo("evil")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        for name in ("../escape", "C:/escape", "/escape", "..\\escape", "%2e%2e/escape", link,
                     "other/" + PREFIX.upper() + "_ANALYTIC.TIF"):
            with self.assertRaises(APIError):
                self.stage({**package(), name: b"escape"})
        with self.assertRaisesRegex(APIError, "budget"):
            self.stage({**package(), "large.txt": b"0"*100000}, max_bytes=20000)
        self.assertEqual(list(self.root.iterdir()), [self.source])


if __name__ == "__main__":
    unittest.main()
