"""Synthetic orthorectified RGBN strips with known overlap, masks and colour."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import rasterio
from rasterio.enums import ColorInterp
from rasterio.transform import from_origin
from rasterio.warp import transform_geom
from shapely.geometry import MultiPolygon, Polygon, box, mapping

from spotlite.errors import ImageryError
from spotlite.imagery.advanced_mosaic import advanced_mosaic


class AdvancedMosaicTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "mosaic.tif"
        self.support = self.root / "counts.tif"
        self.crs = "EPSG:32611"
        self.transform = from_origin(410000, 3740000, .8, .8)

    def frame(self, name, rgb, x=0, y=0, valid=None, dtype="uint16"):
        rgb = np.asarray(rgb, dtype=dtype)
        if rgb.ndim == 2:
            rgb = np.stack([rgb] * 3)
        h, w = rgb.shape[1:]
        path = self.root / (name + ".tif")
        t = self.transform
        transform = from_origin(t.c + t.a * x, t.f + t.e * y, t.a, -t.e)
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(
                path, "w", driver="GTiff", width=w, height=h, count=4, dtype=dtype,
                crs=self.crs, transform=transform, tiled=True, blockxsize=128, blockysize=128) as dst:
            dst.write(rgb, indexes=(1, 2, 3))
            dst.write(np.full((h, w), 4095, dtype=dtype), 4)
            if valid is not None:
                dst.write_mask(valid.astype("uint8") * 255)
        return path

    def cut(self, polygon):
        from shapely.affinity import affine_transform
        projected = affine_transform(polygon, self.transform.to_shapely())
        return transform_geom(self.crs, "EPSG:4326", mapping(projected))

    def test_strip_count_valid_black_and_gap(self):
        valid = np.ones((16, 16), bool)
        valid[2, 2] = valid[7, 8] = False
        a = self.frame("first", np.zeros((16, 16)), valid=valid)
        b = self.frame("fill", np.full((16, 16), 70), 6)
        c = self.frame("last", np.full((16, 16), 150), 12)
        steps = []
        info = advanced_mosaic([[a, b], [c]], self.out, support_path=self.support, progress=steps.append,
                               method="first", feather_px=0, percentiles=None, balance=False)
        json.dumps(info, allow_nan=False)
        self.assertEqual(info["frames"], [2, 1])
        self.assertEqual(info["support_histogram"], [1, 18 * 16 - 1, 10 * 16])
        self.assertEqual(info["valid_pixels_by_strip"], [22 * 16 - 1, 16 * 16])
        self.assertEqual(info["selected_pixels_by_strip"], [22 * 16 - 1, 6 * 16])
        self.assertEqual(info["overlap_pixels"], 10 * 16)
        self.assertEqual(steps, sorted(steps))
        self.assertEqual((steps[0], steps[-1]), (0., 1.))
        with rasterio.open(self.out) as out, rasterio.open(self.support) as count:
            self.assertEqual(out.transform, self.transform)
            self.assertEqual(out.shape, (16, 28))
            self.assertEqual(out.dtypes, ("uint8",) * 3)
            self.assertEqual(out.colorinterp, (ColorInterp.red, ColorInterp.green, ColorInterp.blue))
            self.assertIsNone(out.nodata)
            self.assertEqual(out.dataset_mask()[0, 0], 255)
            self.assertEqual(out.dataset_mask()[2, 2], 0)
            self.assertEqual(out.read(1)[7, 8], 70)
            self.assertEqual(out.read(1)[0, 14], 0)
            self.assertEqual(out.read(1)[0, -1], 150)
            self.assertEqual(count.read(1)[0, 14], 2)
            self.assertEqual(count.read(1)[0, 7], 1)
            self.assertEqual(count.read(1)[2, 2], 0)
            self.assertTrue((count.dataset_mask() == 255).all())
        self.assertFalse(list(self.root.glob("*.msk")))

    def test_balance_uses_overlap_paths_and_handles_changed_objects(self):
        # Strips A and C have no direct overlap. B has a transient bright
        # patch within A, and a masked patch within C.
        base = np.random.default_rng(16).integers(4, 116, (3, 80, 400), dtype="uint16") * 2
        a = self.frame("a", base[:, :, :160])
        second = base[:, :, 120:280] * 2 + np.array([6, 20, 48])[:, None, None]
        second[:, :7, :40] = 2000
        second[:, 40:60, 120:] = 4000
        clear = np.ones(second.shape[1:], bool)
        clear[40:60, 120:] = False
        b = self.frame("b", second, 120, valid=clear)
        c = self.frame("c", base[:, :, 240:] + np.array([10, 20, 30])[:, None, None], 240)
        report = advanced_mosaic([a, b, c], self.out, method="first", feather_px=0, percentiles=None)
        self.assertEqual([r["anchor"] for r in report["balance"]], [1, 1, 1])
        np.testing.assert_allclose(report["balance"][1]["gain"], [.5] * 3)
        np.testing.assert_allclose(report["balance"][1]["offset"], [-3, -10, -24])
        np.testing.assert_allclose(report["balance"][2]["offset"], [-10, -20, -30])
        self.assertLess(report["balance"][0]["matches"][0]["inliers"], 80 * 40)
        with rasterio.open(self.out) as out:
            np.testing.assert_array_equal(out.read(), base)

    def test_cutline_hole_and_uncut_strip_previews(self):
        a = self.frame("a", np.full((64, 64), 70))
        b = self.frame("b", np.full((64, 64), 170))
        cutline = self.cut(Polygon(box(8, 8, 56, 56).exterior, [box(20, 20, 32, 32).exterior]))
        previews = [self.root / f"strip-{i}.tif" for i in (1, 2)]
        result = advanced_mosaic([a, b], self.out, method="first", feather_px=0, balance=False,
                                 cutlines=[cutline, None], support_path=self.support, percentiles=None,
                                 max_side=32, strip_previews=previews)
        self.assertTrue(result["preview"])
        self.assertEqual(result["overlap_pixels"], 24 * 24 - 6 * 6)
        with rasterio.open(self.out) as out, rasterio.open(self.support) as support:
            self.assertEqual(out.shape, (32, 32))
            self.assertEqual(out.res, (1.6, 1.6))
            self.assertEqual(out.read(1)[0, 0], 170)
            self.assertEqual(out.read(1)[7, 7], 70)
            self.assertEqual(out.read(1)[12, 12], 170)
            self.assertEqual(support.read(1)[12, 12], 1)
            for file, level in zip(previews, (70, 170)):
                with rasterio.open(file) as layer:
                    self.assertEqual(layer.bounds, out.bounds)
                    self.assertEqual(layer.transform, out.transform)
                    self.assertTrue(np.all(layer.read() == level))
                    self.assertTrue(np.all(layer.dataset_mask() == 255))

    def test_graph_cut_avoids_high_disagreement_patch(self):
        a = self.frame("a", np.full((96, 96), 30))
        second = np.full((96, 96), 50)
        second[37:65, 19:45] = 250
        b = self.frame("b", second, 32)
        advanced_mosaic([a, b], self.out, method="seam", feather_px=0, balance=False, percentiles=None)
        with rasterio.open(self.out) as out:
            values = out.read(1)
        self.assertTrue(np.all(values[:, :32] == 30))
        self.assertTrue(np.all(values[:, 96:] == 50))
        # A straight mid-overlap cut would split the changed feature in two.
        patch_values = np.unique(values[37:65, 51:77])
        self.assertEqual(len(patch_values), 1)
        self.assertIn(patch_values[0], (30, 250))

    def test_multi_polygon_and_disconnected_color_groups(self):
        a = self.frame("a", np.full((64, 64), 70))
        b = self.frame("b", np.full((64, 64), 110), 80)
        cut = self.cut(MultiPolygon([box(0, 0, 15, 15), box(24, 24, 39, 39)]))
        report = advanced_mosaic([a, b], self.out, cutlines=[cut, None], percentiles=None)
        self.assertEqual(report["valid_pixels_by_strip"], [2 * 15 * 15, 64 * 64])
        self.assertEqual(report["overlap_pixels"], 0)
        self.assertEqual([row["anchor"] for row in report["balance"]], [1, 2])
        self.assertTrue(report["warnings"])
        with rasterio.open(self.out) as out:
            self.assertEqual(out.read(1)[8, 8], 70)
            self.assertEqual(out.read(1)[30, 30], 70)
            self.assertEqual(out.dataset_mask()[20, 20], 0)
            self.assertEqual(out.read(1)[8, 90], 110)

    def test_scaled_sixteen_bit_rgb_stretch_and_gamma(self):
        levels = np.arange(101) * 10 + 100
        p = self.frame("ramp", np.tile(levels, (32, 1)))
        with rasterio.open(p, "r+") as src:
            src.scales = (.1, .2, .3, 1.)
            src.offsets = (5., 6., 7., 0.)
        report = advanced_mosaic([p], self.out, percentiles=(0, 100), gamma=2)
        np.testing.assert_allclose(report["stretch"], [[15, 115], [26, 226], [37, 337]])
        with rasterio.open(self.out) as out:
            np.testing.assert_array_equal(out.read()[:, 0, 0], 0)
            np.testing.assert_allclose(out.read()[:, 0, 25], 128, atol=1)
            np.testing.assert_array_equal(out.read()[:, 0, -1], 255)

    def test_sparse_mask_missing_from_overview(self):
        valid = np.zeros((16, 2400), bool)
        valid[0, 0] = True
        p = self.frame("sparse", np.zeros_like(valid), valid=valid)
        report = advanced_mosaic([p], self.out)
        self.assertEqual(report["covered_pixels"], 1)
        self.assertTrue(report["warnings"])
        with rasterio.open(self.out) as out:
            self.assertEqual(out.dataset_mask()[0, 0], 255)
            self.assertFalse(out.read().any())

    def test_multiple_frame_preview_registration(self):
        # Fractional downsampling with overlapping frames ending at
        # different native offsets must sample the same ground centres.
        y, x = np.mgrid[:241, :1759]
        ground = (2 * y + x) % 211
        a = self.frame("a", ground[:, :1043])
        b = self.frame("b", ground[:, 859:], 859)
        c = self.frame("c", ground)
        layers = [self.root / "ab-preview.tif", self.root / "c-preview.tif"]
        report = advanced_mosaic([[a, b], c], self.out, max_side=1024,
                                 balance=False, percentiles=None, strip_previews=layers)
        self.assertEqual(report["coverage_fraction"], 1)
        self.assertEqual(report["overlap_fraction"], 1)
        with rasterio.open(layers[0]) as first, rasterio.open(layers[1]) as second:
            np.testing.assert_array_equal(first.read(), second.read())
            self.assertEqual(first.transform, second.transform)

    def test_feather_is_invariant_to_output_tile_boundaries(self):
        a = self.frame("a", np.full((129, 520), 20))
        b = self.frame("b", np.full((129, 410), 220), 305)
        for method in ("seam", "first"):
            images = []
            for size in (128, 512):
                path = self.root / f"{method}-{size}.tif"
                with patch("spotlite.imagery.advanced_mosaic._TILE", size):
                    advanced_mosaic([a, b], path, method=method, feather_px=36, balance=False, percentiles=None)
                with rasterio.open(path) as out:
                    images.append(out.read(1))
            np.testing.assert_array_equal(*images)
            cross_section = images[0][64].astype(int)
            self.assertGreater(np.unique(cross_section).size, 15)
            self.assertLess(np.max(np.abs(np.diff(cross_section))), 12)
            self.assertTrue(np.all(cross_section[:305] == 20))
            self.assertTrue(np.all(cross_section[520:] == 220))

    def test_median_excludes_nonfinite_and_nodata(self):
        data = np.full((32, 32), 100.)
        data[3, 4] = np.nan
        a = self.frame("a", data, dtype="float32")
        b = self.frame("b", np.full((32, 32), 20))
        c = self.frame("c", np.full((32, 32), 240))
        with rasterio.open(c, "r+") as dst:
            dst.nodata = 0
            dst.write(np.zeros((1, 1), "uint16"), 2, window=rasterio.windows.Window(1, 1, 1, 1))
        info = advanced_mosaic([a, b, c], self.out, method="median", balance=False, percentiles=None)
        self.assertEqual(info["rendered_feather_px"], 0)
        self.assertIsNone(info["selected_pixels_by_strip"])
        self.assertEqual(info["support_histogram"], [0, 0, 2, 1022])
        with rasterio.open(self.out) as out:
            self.assertEqual(out.read(1)[3, 4], 130)
            self.assertEqual(out.read(1)[1, 1], 60)
            self.assertEqual(out.read(1)[0, 0], 100)

    def test_guardrails_clean_outputs(self):
        a = self.frame("a", np.ones((64, 64)))
        b = self.frame("b", np.ones((64, 64)), x=1.2)
        c = self.frame("c", np.ones((64, 64)), x=42000, y=42000)
        for other in [a, b, c]:
            with self.assertRaises(ImageryError):
                advanced_mosaic([a, other], self.out)
        for kwargs in [
            dict(method="unknown"), dict(gamma=float("nan")), dict(percentiles=(98, 2)), dict(max_side=2049),
            dict(feather_px=-1), dict(balance=1), dict(cutlines=[]), dict(support_path=self.out),
            dict(cutlines=[dict(type="Point", coordinates=[0, 0])]),
            dict(cutlines=[self.cut(box(-100, -30, -20, -10))]),
            dict(cutlines=[mapping(Polygon([(0, 0), (1, 1), (1, 0), (0, 1), (0, 0)]))]),
        ]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ImageryError):
                advanced_mosaic([a], self.out, **kwargs)
            self.assertFalse(self.out.exists())
        self.support.write_bytes(b"keep")
        with self.assertRaises(ImageryError):
            advanced_mosaic([a], self.out, support_path=self.support)
        self.assertEqual(self.support.read_bytes(), b"keep")
        self.assertFalse(self.out.exists())

    def test_abort_does_not_publish_partial_outputs(self):
        a = self.frame("a", np.ones((512, 1024)))

        def interrupt(fraction):
            if fraction > .2:
                raise InterruptedError

        with self.assertRaises(InterruptedError):
            advanced_mosaic([a], self.out, progress=interrupt, support_path=self.support,
                            max_side=1024, strip_previews=[self.root / "strip.tif"])
        self.assertEqual(list(self.root.iterdir()), [a])


if __name__ == "__main__":
    unittest.main()
