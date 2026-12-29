"""Offline tests for bounded native Quickview COG range batching."""
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np
import rasterio
from rasterio.shutil import copy as copy_raster
from rasterio.transform import from_origin
from rasterio.windows import Window

from spotlite.api import range_io
from spotlite.errors import APIError


class Partial:
    status_code = 206

    def __init__(self, data, left, right, etag):
        self.headers = {"Content-Range": f"bytes {left}-{right}/{len(data)}", "ETag": etag}
        self.content = memoryview(data)[left:right + 1]

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def iter_content(self, size):
        for i in range(0, len(self.content), size):
            yield self.content[i:i + size]


class Storage:
    def __init__(self, raw):
        self.raw = raw
        self.calls = []
        self.etag = '"v1"'

    def __call__(self, left, right):
        self.calls.append((left, right))
        return Partial(self.raw, left, right, self.etag)


class PrefetchTests(unittest.TestCase):
    def test_cache_holes_sparse_ranges_and_short_last_block(self):
        data = bytes(range(256)) * 32 + b"end"
        storage = Storage(data)
        store = range_io.RangeStore(storage, block_size=1024, cache_bytes=9 * 1024)
        self.assertEqual(store.read(2048, 32), data[2048:2080])
        # Existing block 2 and untouched blocks 5–6 must stay out of the plan.
        self.assertTrue(store._prefetch([(64, 5000), (4096, 99), (7310, 885)]))
        self.assertEqual(storage.calls, [(0, 0), (2048, 3071), (0, 2047), (3072, 5119), (7168, 8194)])
        self.assertEqual(store.read(0, 5120), data[:5120])
        self.assertEqual(store.read(7168, 5000), data[7168:])
        self.assertEqual(store.stats().requests, 5)
        self.assertEqual(store.stats().received_bytes, 1 + 6 * 1024 + 3)
        self.assertEqual(store.stats().cache_hits, 7)

    def test_budget_and_validation_skip_without_partial_transfer(self):
        raw = bytes(8192)
        for options, tiles in [
            ({"max_bytes": 4096}, [(0, 2048), (4096, 2048)]),  # includes one-byte probe
            ({"max_requests": 2}, [(0, 2048), (4096, 2048)]),
            ({"cache_bytes": 3072}, [(0, 4096)]),
            ({}, [(0, 0)]), ({}, [(0, 8193)]), ({}, [(False, 1024)]),
            ({}, [(0, 2048), (-1, 1)]), ({}, [(0, 1024)] * 257),
            ({}, [(0, 16), (2048, 12)]),  # no adjacent blocks
        ]:
            with self.subTest(options=options, tiles=tiles[:2]):
                storage = Storage(raw)
                store = range_io.RangeStore(storage, block_size=1024, **options)
                self.assertFalse(store._prefetch(tiles))
                self.assertEqual(storage.calls, [(0, 0)])
        store = range_io.RangeStore(Storage(raw), block_size=1024, cache_bytes=3072)
        store.read(0, 1)
        self.assertFalse(store._prefetch([(1024, 3072)]))
        self.assertEqual(store.read(0, 2), raw[:2])
        self.assertEqual(store.stats().requests, 2)

    def test_exact_caps_split_and_normal_read_budget_still_enforced(self):
        raw = bytes(5 * 1024**2)
        storage = Storage(raw)
        store = range_io.RangeStore(storage, max_bytes=len(raw) + 1, max_requests=3)
        self.assertTrue(store._prefetch([(0, len(raw))]))
        self.assertEqual(storage.calls, [(0, 0), (0, 4 * 1024**2 - 1), (4 * 1024**2, len(raw) - 1)])
        self.assertEqual(store.stats().received_bytes, len(raw) + 1)
        store = range_io.RangeStore(Storage(raw), block_size=1024, max_bytes=2048)
        self.assertFalse(store._prefetch([(0, 2048)]))
        with self.assertRaises(APIError):
            store.read(0, 2048)
        self.assertEqual(store.stats().received_bytes, 1025)

    def test_identity_change_aborts_before_cache_population(self):
        storage = Storage(bytes(4096))
        store = range_io.RangeStore(storage, block_size=1024)
        storage.etag = '"v2"'
        with self.assertRaisesRegex(APIError, "changed"):
            store._prefetch([(0, 2048)])
        self.assertEqual(store.stats().received_bytes, 1)
        with self.assertRaisesRegex(APIError, "changed"):
            store.read(0, 10)

    def test_unsupported_metadata_and_tile_count_fall_back(self):
        storage = Storage(bytes(8192))
        store = range_io.RangeStore(storage, block_size=1024)
        src = SimpleNamespace(dtypes=("uint8",) * 4, width=8192, height=8192,
                              profile=dict(tiled=True, interleave="pixel", compress="deflate"),
                              block_shapes=((128, 128),) * 4)
        for value in [None, "-1", "999999999999", "invalid", "0", "8193"]:
            src.get_tag_item = lambda *a, **kw: value
            range_io._prefetch_rgb_tiles(store, src, Window(0, 0, 1024, 1024))
        src.get_tag_item = lambda *a, **kw: self.fail("Unexpected TIFF tile metadata query")
        range_io._prefetch_rgb_tiles(store, src, Window(0, 0, 2049, 2049))
        src.profile["interleave"] = "band"
        range_io._prefetch_rgb_tiles(store, src, Window(0, 0, 1024, 1024))
        src.profile.update(interleave="pixel", compress=None)
        range_io._prefetch_rgb_tiles(store, src, Window(12, 13, 1024, 1024))
        self.assertEqual(storage.calls, [(0, 0)])


class QuickviewCropTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def fixture(self, bands, *, compression="DEFLATE"):
        # The native crop includes only part of each TIFF row. A naive
        # continuous read from the first to last tile would include gaps.
        path = self.root / f"source-{bands}.tif"
        cog = self.root / f"cog-{bands}.tif"
        shape = (2048, 2560)
        data = np.random.default_rng(17).integers(0, 64, (bands, *shape), dtype="uint8")
        valid = np.full(shape, 255, dtype="uint8")
        valid[840:970, 210:340] = 0
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(
                path, "w", driver="GTiff", count=bands, width=shape[1], height=shape[0],
                transform=from_origin(500000, 3500000, .8, .8), crs="EPSG:32611",
                tiled=True, blockxsize=256, blockysize=256, dtype="uint8", interleave="pixel") as dst:
            dst.write(data)
            dst.write_mask(valid)
        copy_raster(path, cog, driver="COG", BLOCKSIZE=256, COMPRESS=compression, OVERVIEWS="NONE")
        return cog.read_bytes(), data, valid

    def crop(self, raw, name, window, *, side=2048, collection="quickview-visual"):
        storage = Storage(raw)
        item = SimpleNamespace(id="tile", outcome_id="capture", collection=collection, datetime="2025-02-08")
        path = self.root / f"{name}.tif"
        with patch.object(range_io, "resolve_delivery", return_value="synthetic"), patch.object(
                range_io, "_open", side_effect=lambda *a, byte_range: storage(*byte_range)):
            stats = range_io.remote_chip(None, item, path, window=window, max_side=side)
        self.assertEqual(stats.requests, len(storage.calls))
        self.assertEqual(stats.received_bytes, sum(b - a + 1 for a, b in storage.calls))
        return stats, storage.calls, path

    def test_large_native_crops_are_identical_with_fewer_requests(self):
        for bands, compression, window in [(3, "DEFLATE", (71, 185, 1714, 1714)),
                                            (4, "DEFLATE", (71, 185, 1714, 1714)),
                                            (4, "NONE", (256, 0, 1280, 1280))]:
            with self.subTest(bands=bands, compression=compression):
                raw, data, valid = self.fixture(bands, compression=compression)
                suffix = f"{bands}-{compression}"
                with patch.object(range_io, "_prefetch_rgb_tiles"):
                    baseline, calls, _ = self.crop(raw, "ordinary-" + suffix, window)
                actual, batched, output = self.crop(raw, "batched-" + suffix, window)
                self.assertLess(actual.requests, baseline.requests)
                self.assertEqual(actual.received_bytes, baseline.received_bytes)
                self.assertLess(actual.received_bytes, actual.object_bytes)
                self.assertEqual({a // 262144 for a, _ in calls},
                                 {i for a, b in batched for i in range(a // 262144, b // 262144 + 1)})
                x, y, w, h = window
                with rasterio.open(output) as dst:
                    np.testing.assert_array_equal(dst.read(), data[:, y:y+h, x:x+w])
                    np.testing.assert_array_equal(dst.dataset_mask(), valid[y:y+h, x:x+w])
                    self.assertAlmostEqual(dst.bounds.left, 500000 + .8 * x)

    def test_small_overview_and_other_collections_skip_metadata_planning(self):
        raw, _, _ = self.fixture(3)
        with patch.object(range_io, "_prefetch_rgb_tiles") as plan:
            self.crop(raw, "small", (17, 24, 64, 64))
            self.crop(raw, "downscaled", (0, 0, 2048, 2048), side=1024)
            self.crop(raw, "other", (0, 0, 1024, 1024), collection="quickview-visual-thumb")
            self.crop(raw, "overview", None, side=1024)
            plan.assert_not_called()


if __name__ == "__main__":
    unittest.main()
