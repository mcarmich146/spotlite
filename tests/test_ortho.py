"""Synthetic RPC00B sensor with a known 12-pixel shift per 40 m of height."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import warnings

import numpy as np
import rasterio
from rasterio.enums import ColorInterp, MaskFlags
from rasterio.errors import NotGeoreferencedWarning, TransformWarning
from rasterio.rpc import RPC
from rasterio.transform import from_origin
from rasterio.warp import transform

from spotlite.errors import ImageryError
from spotlite.imagery.ortho import OrthoGrid, orthorectify, plan_grid, read_rpc


def sensor(lon=-99.0):
    # Sample = normalized longitude + 0.5 * normalized elevation.
    # Line = -normalized latitude.  RPC offsets refer to pixel centres.
    den = [1.] + [0.] * 19
    return RPC(line_off=59.5, samp_off=59.5, line_scale=60, samp_scale=60,
               lat_off=21., lat_scale=.0006, long_off=lon, long_scale=.0006,
               height_off=0., height_scale=100.,
               line_num_coeff=[0., 0., -1.] + [0.] * 17, line_den_coeff=den,
               samp_num_coeff=[0., 1., 0., .5] + [0.] * 16, samp_den_coeff=den)


def sidecar_text(rpc, *, numbered=False):
    lines = []
    for key, value in rpc.to_gdal().items():
        if numbered and key.endswith("_COEFF"):
            for number, coeff in enumerate(value.split(), 1):
                lines.append(f"{key}_{number}: {coeff}")
        else:
            unit = " meters" if key.startswith("HEIGHT") else ""
            lines.append(f"{key}: {value}{unit}")
    return "\n".join(lines)


class OrthoTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        context = warnings.catch_warnings()
        context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        warnings.simplefilter("ignore", NotGeoreferencedWarning)
        warnings.simplefilter("ignore", TransformWarning)
        self.source = self.frame("first_analytic.tif", sensor())
        self.destination = self.root / "ortho.tif"

    def frame(self, name, rpc, *, mask=False, rgb=False):
        path = self.root / name
        values = np.broadcast_to(np.array([1000, 2000, 3000, 4000], "uint16")[:, None, None],
                                 (4, 120, 120)).copy()
        values[:, :, :5] = 0
        values[:, :, 58:63] += 5000
        # Deliberately incorrect affine metadata catches accidental affine warps.
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(
            path, "w", driver="GTiff", width=120, height=120, count=4, dtype="uint16",
            rpcs=rpc, nodata=0, transform=from_origin(10, 30, .01, .01), crs="EPSG:4326"
        ) as dst:
            dst.write(values)
            dst.scales = (.1, .2, .3, .4)
            dst.offsets = (1., 2., 3., 4.)
            if rgb:
                dst.colorinterp = (ColorInterp.red, ColorInterp.green, ColorInterp.blue,
                                   ColorInterp.undefined)
            if mask:
                valid = np.full((120, 120), 255, dtype="uint8")
                valid[:, 20:30] = 0
                dst.write_mask(valid)
        return path

    def dem(self, *, hole=False, west=-99.002, unit=None, crs="EPSG:4326", datum=None):
        path = self.root / "Terrain TEST.tif"
        values = np.full((400, 400), 40., dtype="float32")
        if hole:
            values[198:201, 198:201] = -9999.
        with rasterio.open(path, "w", driver="GTiff", width=400, height=400, count=1,
                           dtype="float32", transform=from_origin(west, 21.002, .00001, .00001),
                           crs=crs, nodata=-9999) as dst:
            dst.write(values, 1)
            if unit:
                dst.set_band_unit(1, unit)
            if datum:
                dst.update_tags(VERTICAL_DATUM=datum)
        return path

    def quality(self, values):
        path = self.root / "quality.tif"
        with rasterio.open(path, "w", driver="GTiff", width=values.shape[1], height=values.shape[0],
                           count=1, dtype="uint8", nodata=0) as dst:
            dst.write(values, 1)
        return path

    def pixel(self, ds, sample, height=0):
        lon = -99 + (sample - 60) * .00001 - height * .000003
        x, y = transform("EPSG:4326", ds.crs, [lon], [21.])
        return ds.index(x[0], y[0])

    def test_embedded_and_aligned_grid_across_frames(self):
        second = self.frame("second.tif", sensor(-98.9994), rgb=True)
        self.assertEqual(read_rpc(self.source).long_off, -99)
        grid = plan_grid([self.source, second], height_m=0)
        self.assertEqual(grid.crs.to_epsg(), 32614)
        self.assertAlmostEqual(grid.transform.a, .8)
        self.assertAlmostEqual(grid.transform.e, -.8)
        origins = []
        for frame in (self.source, second):
            output = self.root / ("ortho-" + frame.name)
            result = orthorectify(frame, output, grid=grid, height_m=0)
            self.assertEqual(result, output)
            with rasterio.open(output) as ds:
                self.assertLess(ds.width, grid.width)
                for index in ((ds.transform.c - grid.transform.c) / grid.transform.a,
                              (ds.transform.f - grid.transform.f) / grid.transform.e):
                    self.assertAlmostEqual(index, round(index), places=6)
                origins.append(ds.transform.c)
                self.assertEqual(ds.dtypes, ("uint16",) * 4)
                self.assertIn(MaskFlags.per_dataset, ds.mask_flag_enums[0])
                self.assertFalse(Path(str(output) + ".msk").exists())
                self.assertEqual(ds.colorinterp[:3], (ColorInterp.red, ColorInterp.green, ColorInterp.blue))
                self.assertEqual(ds.descriptions[-1], "Near Infrared")
                self.assertGreater(np.count_nonzero(ds.dataset_mask()), 8000)
                if frame == self.source:
                    self.assertEqual(ds.scales, (.3, .2, .1, .4))
                    self.assertEqual(ds.offsets, (3., 2., 1., 4.))
                    self.assertEqual(ds.tags()["SOURCE_BAND_ORDER"], "BGRN")
                else:
                    self.assertEqual(ds.scales, (.1, .2, .3, .4))
                    self.assertEqual(ds.tags()["SOURCE_BAND_ORDER"], "RGBN")
        self.assertLess(origins[0], origins[1])

    def test_numbered_and_grouped_sidecar_without_embedded_rpc(self):
        src = self.frame("legacy_analytic.tif", None)
        sidecar = self.root / "legacy_analytic_rpc.txt"
        for numbered in (True, False):
            with self.subTest(numbered=numbered):
                sidecar.write_text(sidecar_text(sensor(), numbered=numbered))
                self.assertEqual(read_rpc(src).samp_num_coeff, sensor().samp_num_coeff)
        other = sidecar.rename(self.root / "other.txt")
        grid = plan_grid([src], rpc_paths=[other], height_m=0, dst_crs=32614)
        path = orthorectify(src, self.destination, grid=grid, rpc_path=other,
                            band_order="RGBN", height_m=0)
        with rasterio.open(path) as ds:
            i, j = self.pixel(ds, 60)
            np.testing.assert_array_equal(ds.read()[:, i, j], [6000, 7000, 8000, 9000])

    def test_constant_height_and_ellipsoidal_dem_move_the_same_object(self):
        dem = self.dem()
        grid = plan_grid([self.source], height_m=0)
        raised = plan_grid([self.source], height_m=40)
        terrain = plan_grid([self.source], dem=dem)
        np.testing.assert_allclose(raised.bounds, terrain.bounds, atol=.01, rtol=0)
        self.assertLess(raised.bounds[0], grid.bounds[0] - 10)
        for i, options in enumerate((dict(height_m=0), dict(height_m=40), dict(dem=dem))):
            output = self.root / f"warp-{i}.tif"
            orthorectify(self.source, output, grid=grid, crop=False, **options)
            with rasterio.open(output) as ds:
                self.assertEqual(ds.transform, grid.transform)
                values = ds.read(1)
                p0, p40 = self.pixel(ds, 60), self.pixel(ds, 60, 40)
                self.assertEqual(values[p40 if i else p0], 8000)
                self.assertEqual(values[p0 if i else p40], 3000)
                self.assertEqual(ds.tags()["HEIGHT_MODEL"],
                                 "ellipsoidal_constant" if i != 2 else "ellipsoidal_dem")

    def test_local_elevation_controls_warp_within_a_single_frame(self):
        dem = self.dem()
        with rasterio.open(dem, "r+") as ds:
            values = ds.read(1)
            values[200:] = 0
            ds.write(values, 1)
        grid = plan_grid([self.source], dem=dem)
        orthorectify(self.source, self.destination, grid=grid, dem=dem)
        with rasterio.open(self.destination) as ds:
            values = ds.read(1)
            # Same bright stripe, 40 m northern terrain, 0 m southern terrain.
            for latitude, longitude in [(21.0003, -99.00012), (20.9997, -99.)]:
                x, y = transform("EPSG:4326", ds.crs, [longitude], [latitude])
                self.assertEqual(values[ds.index(x[0], y[0])], 8000)

    def test_quality_mask_applied_before_resampling(self):
        frame = self.frame("masked.tif", sensor(), mask=True)
        grid = plan_grid([frame], height_m=0)
        quality = np.ones((120, 120), dtype="uint8")
        quality[:, 35:45] = 2
        quality[:, 54:66] = 3
        quality[:, 75:85] = 0
        quality[:, 95:105] = 255
        orthorectify(frame, self.destination, grid=grid, cloud_mask=self.quality(quality), height_m=0)
        with rasterio.open(self.destination) as ds:
            values = ds.read()
            mask = ds.dataset_mask()
            for sample in [2, 25, 40, 60, 80, 100]:
                i, j = self.pixel(ds, sample)
                self.assertEqual(mask[i, j], 0)
                self.assertTrue(np.all(values[:, i, j] == 0))
            self.assertEqual(mask[self.pixel(ds, 110)], 255)
            # Bright pixels inside cloud region must never bleed into valid edges.
            self.assertEqual(values.max(), 4000)
            self.assertEqual(int(ds.tags()["VALID_PIXELS"]), np.count_nonzero(mask))

    def test_bounded_warps_across_internal_block_boundaries(self):
        grid = plan_grid([self.source], height_m=0, resolution=.2)
        self.assertGreater(grid.width, 512)
        self.assertGreater(grid.height, 512)
        warped_shapes = []
        warp = rasterio.warp.reproject

        def record_shape(source, target, **kwargs):
            warped_shapes.append(target.shape)
            return warp(source, target, **kwargs)

        with patch("rasterio.warp.reproject", side_effect=record_shape):
            orthorectify(self.source, self.destination, grid=grid, height_m=0)
        self.assertEqual(len(warped_shapes), 4)
        self.assertTrue(all(c == 4 and h <= 512 and w <= 512 for c, h, w in warped_shapes))
        with rasterio.open(self.destination) as ds:
            self.assertTrue(ds.dataset_mask()[510:514, 510:514].all())
            np.testing.assert_array_equal(ds.read(1)[510:514, 510:514], 3000)

    def test_invalid_terrain(self):
        for height in [None, True, float("inf"), float("nan"), -1001, 10001]:
            with self.subTest(height=height), self.assertRaises(ImageryError):
                plan_grid([self.source], height_m=height)
        with self.assertRaises(ImageryError):
            plan_grid([self.source], height_m=0, dem=self.dem())
        for options in (dict(hole=True), dict(west=-97.), dict(unit="ft"),
                        dict(datum="EGM96"), dict(crs="EPSG:4326+5773")):
            with self.subTest(**options), self.assertRaises(ImageryError):
                plan_grid([self.source], dem=self.dem(**options))

    def test_rejects_bad_rpc(self):
        path = self.root / "bad.txt"
        src = self.frame("no_model.tif", None)
        with self.assertRaises(ImageryError):
            read_rpc(src)
        with self.assertRaises(ImageryError):
            read_rpc(self.source, path)
        path.write_text(sidecar_text(sensor(-98.8)))
        with self.assertRaises(ImageryError):
            read_rpc(self.source, path)
        for bad in ("", "X" * 65537, sidecar_text(sensor()) + "\nHEIGHT_OFF: 3",
                    sidecar_text(sensor()).replace("HEIGHT_OFF: 0.0 meters", "HEIGHT_OFF: "),
                    sidecar_text(sensor()).replace("HEIGHT_OFF: 0.0 meters", "HEIGHT_OFF: nan"),
                    sidecar_text(sensor()).replace("LINE_SCALE: 60", "LINE_SCALE: -60"),
                    sidecar_text(sensor()).replace("LINE_NUM_COEFF:", "LINE_NUM_COEFF: 1"),
                    sidecar_text(sensor()).replace("SAMP_DEN_COEFF: 1", "SAMP_DEN_COEFF: 0"),
                    sidecar_text(sensor()).replace("SAMP_NUM_COEFF: 0.0 1.0", "SAMP_NUM_COEFF: 0.0 0.0")):
            path.write_text(bad)
            with self.subTest(prefix=bad[:100]), self.assertRaises(ImageryError):
                read_rpc(src, path)

    def test_frame_and_sidecar_input_constraints(self):
        for bands, dtype, nodata in [(3, "uint16", 0), (4, "uint8", 0), (4, "uint16", 65535)]:
            src = self.root / "wrong.tif"
            with rasterio.open(src, "w", driver="GTiff", width=120, height=120, count=bands,
                               dtype=dtype, nodata=nodata, rpcs=sensor()):
                pass
            with self.assertRaises(ImageryError):
                read_rpc(src)
        metadata = self.root / "source.txt"
        metadata.write_text(sidecar_text(sensor()))
        alias = self.root / "alias.txt"
        alias.symlink_to(metadata)
        with self.assertRaises(ImageryError):
            read_rpc(self.source, alias)

    def test_invalid_grid_and_atomic_output(self):
        for options in (dict(dst_crs=4326), dict(dst_crs=2277), dict(resolution=-1),
                        dict(resolution=.00001), dict(resolution=float("inf")), dict(rpc_paths=[])):
            with self.subTest(**options), self.assertRaises(ImageryError):
                plan_grid([self.source], height_m=0, **options)
        elsewhere = OrthoGrid("EPSG:32614", from_origin(10, 20, .8, .8), 100, 100)
        with self.assertRaises(ImageryError):
            orthorectify(self.source, self.destination, grid=elsewhere, height_m=0)
        grid = plan_grid([self.source], height_m=0)
        for shape in [(120, 119), (120, 120)]:
            mask = self.quality(np.full(shape, 3, dtype="uint8"))
            with self.assertRaises(ImageryError):
                orthorectify(self.source, self.destination, grid=grid, height_m=0, cloud_mask=mask)
            self.assertFalse(self.destination.exists())
            self.assertEqual({p.name for p in self.root.iterdir()}, {self.source.name, mask.name})
        self.destination.write_bytes(b"previous output")
        with self.assertRaises(ImageryError):
            orthorectify(self.source, self.destination, grid=grid, height_m=0)
        self.assertEqual(self.destination.read_bytes(), b"previous output")
