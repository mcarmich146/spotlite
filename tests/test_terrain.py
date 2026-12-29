"""Synthetic sparse GeoTIFFs only. Every HTTP request is replaced."""
from hashlib import sha256
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import rasterio
from rasterio.rpc import RPC
from rasterio.transform import from_origin
from rasterio.windows import Window

from spotlite.errors import ImageryError
from spotlite.imagery import terrain
from spotlite.imagery.ortho import orthorectify, plan_grid

SITE = (-101.004, 31.996, -100.996, 32.004)


def synthetic(tile, path, *, wrong=False, holes=False):
    profile = dict(driver="GTiff", count=1, dtype="float32", tiled=True,
                   sparse_ok=True, blockxsize=256, blockysize=256, compress="deflate")
    if tile is None:
        # A geoid plane, exactly reproduced by bilinear interpolation.
        gt = from_origin(-180 - .5 / 24, 90 + .5 / 24, 1 / 24, 1 / 24)
        with rasterio.open(path, "w", width=8640, height=4321, transform=gt,
                           crs="EPSG:4979", **profile) as ds:
            ds.update_tags(AREA_OR_POINT="Point", target_crs_epsg_code="5773" if wrong else "3855")
            lon = -180 + np.arange(8640) / 24
            lat = 90 - np.arange(1360, 1420)[:, None] / 24
            data = .2 * lon - .3 * lat
            if holes:
                data[:] = np.nan
            ds.write(data.astype("float32"), 1, window=Window(0, 1360, 8640, 60))
    else:
        x, y = tile
        gt = from_origin(x - .5 / 3600 + int(wrong), -y + .5 / 3600, 1 / 3600, 1 / 3600)
        with rasterio.open(path, "w", width=3600, height=3600, transform=gt,
                           crs="EPSG:4326", nodata=-9999, **profile) as ds:
            ds.update_tags(AREA_OR_POINT="Point")
            values = np.full((128, 128), -9999 if holes else 800 + x + 2 * y, dtype="float32")
            ds.write(values, 1, window=Window(3472 if x == -102 else 0,
                                             3472 if y == -33 else 0, 128, 128))
    host, key, _ = terrain._location(tile)
    return "https://" + host + key, "e" * 64


class TerrainTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "ellipsoid.tif"
        self.http = self.enterContext(patch("urllib3.HTTPSConnectionPool"))

    def test_explicit_opt_in_bounds_and_existing_file(self):
        for flag in [False, 1, "true", None]:
            with self.assertRaises(ImageryError):
                terrain.prepare_terrain(SITE, self.path, download=flag)
        for site in [None, [], (1, 2, 3), (-180, 0, -179.99, .01), (180, 0, -180, .01),
                     (-1, 0, .1, .1), (0, 0, .45, .4), (1, 49.8, 1.1, 50),
                     (1, 0, 0, 1), (1, 1, float("nan"), 1.01), (1, 2, float("inf"), 2.01)]:
            with self.subTest(site=site), self.assertRaises(ImageryError):
                terrain.prepare_terrain(site, self.path, download=True)
        for margin in [0, -1, 5001, float("nan"), True]:
            with self.assertRaises(ImageryError):
                terrain.prepare_terrain(SITE, self.path, margin_m=margin, download=True)
        self.path.write_bytes(b"unchanged")
        with self.assertRaises(ImageryError):
            terrain.prepare_terrain(SITE, self.path, download=True)
        self.assertEqual(self.path.read_bytes(), b"unchanged")
        self.http.assert_not_called()

    def test_tile_names(self):
        site = (-101.51, 32.2, -101.4, 32.32)
        self.assertEqual(terrain._plan(site, 1000)[4], [(-102, -33)])
        host, key, _ = terrain._location((-102, -33))
        self.assertEqual(host, "copernicus-dem-30m.s3.eu-central-1.amazonaws.com")
        base = "Copernicus_DSM_COG_10_N32_00_W102_00_DEM"
        self.assertEqual(key, f"/{base}/{base}.tif")
        self.assertIn("_S05_00_E009_00_DEM", terrain._location((9, 4))[1])
        self.assertEqual(terrain._location(None)[:2], ("cdn.proj.org", "/us_nga_egm08_25.tif"))

    def test_four_tiles_geoid_interpolation_and_ortho_compatibility(self):
        with patch.object(terrain, "_download", side_effect=synthetic) as fetch:
            result = terrain.prepare_terrain(SITE, self.path, download=True)
        self.assertEqual(result, self.path)
        self.assertEqual(fetch.call_count, 5)
        self.assertEqual(list(self.root.iterdir()), [self.path])
        with rasterio.open(self.path) as ds:
            self.assertLess(ds.bounds.left, SITE[0] - .01)
            self.assertGreater(ds.bounds.top, SITE[3] + .009)
            self.assertEqual(ds.units, ("m",))
            tags = ds.tags()
            self.assertIn("WorldDEM-30", tags["ATTRIBUTION"])
            self.assertIn("us_nga_egm08_25.tif", tags["GEOID_URL"])
            self.assertEqual(tags["DSM_4_SHA256"], "e" * 64)
            self.assertEqual(tags["VERTICAL_DATUM"], "WGS84 ELLIPSOIDAL")
            self.assertEqual(ds.crs.to_epsg(), 4326)
            data = ds.read(1)
            rows, cols = np.indices(data.shape)
            lon = np.round((ds.transform.c + (cols + .5) / 3600) * 3600) / 3600
            lat = np.round((ds.transform.f - (rows + .5) / 3600) * 3600) / 3600
            expected = 800 + np.floor(lon) + 2 * np.floor(-lat) + .2 * lon - .3 * lat
            np.testing.assert_allclose(data, expected, rtol=0, atol=.0001)
        # Feed the resulting DEM through the public RPC pipeline at the tile junction.
        denominator = [1.] + [0.] * 19
        rpc = RPC(line_off=49.5, samp_off=49.5, line_scale=50, samp_scale=50,
                  lat_off=32., lat_scale=.0005, long_off=-101., long_scale=.0005,
                  height_off=600., height_scale=100.,
                  line_num_coeff=[0., 0., -1.] + [0.] * 17, line_den_coeff=denominator,
                  samp_num_coeff=[0., 1., 0., .1] + [0.] * 16, samp_den_coeff=denominator)
        source = self.root / "frame.tif"
        with rasterio.open(source, "w", driver="GTiff", count=4, height=100, width=100,
                           dtype="uint16", nodata=0, rpcs=rpc) as ds:
            ds.write(np.full((4, 100, 100), 800, dtype="uint16"))
        grid = plan_grid([source], dem=self.path)
        result = orthorectify(source, self.root / "ortho.tif", grid=grid, dem=self.path)
        with rasterio.open(result) as ds:
            self.assertEqual(ds.tags()["HEIGHT_MODEL"], "ellipsoidal_dem")
            self.assertGreater(np.count_nonzero(ds.dataset_mask()), 10000)

    def test_malformed_and_missing_data_cleaned_up(self):
        for geoid in (False, True):
            for issue in ("holes", "wrong"):
                def fake(tile, path):
                    return synthetic(tile, path, **{issue: (tile is None) == geoid})

                with (self.subTest(geoid=geoid, issue=issue),
                      patch.object(terrain, "_download", side_effect=fake),
                      self.assertRaises(ImageryError)):
                    terrain.prepare_terrain(SITE, self.path, download=True)
                self.assertEqual(list(self.root.iterdir()), [])

    def response(self, status=200, headers=None, body=b"II*\x00abcd"):
        response = MagicMock()
        response.status = status
        response.headers = headers or {}
        response.stream.return_value = [body]
        conn = self.http.return_value.__enter__.return_value
        conn.urlopen.return_value.__enter__.return_value = response
        return conn, response

    def test_https_no_redirects_no_encoded_or_incomplete_downloads(self):
        for status, headers, data in [(302, {"Location": "https://example.org/"}, b""),
                                      (403, {}, b""), (200, {"Content-Encoding": "gzip"}, b""),
                                      (200, {"Content-Length": "9999999999"}, b""),
                                      (200, {"Content-Length": "20"}, b"x" * 8),
                                      (200, {}, b"Not TIFF!")]:
            conn, response = self.response(status, headers, data)
            with self.subTest(status=status, headers=headers), self.assertRaises(ImageryError):
                terrain.prepare_terrain(SITE, self.path, download=True)
            self.assertEqual(list(self.root.iterdir()), [])
            self.assertFalse(conn.urlopen.call_args.kwargs["redirect"])
            self.assertFalse(conn.urlopen.call_args.kwargs["retries"])
            self.assertEqual(conn.urlopen.call_args.kwargs["headers"], {"Accept-Encoding": "identity"})
            self.assertEqual(self.http.call_args.kwargs["cert_reqs"], "CERT_REQUIRED")
            if status != 200:
                response.stream.assert_not_called()

    def test_public_geoid_download_records_hash(self):
        data = b"II*\x00abcd"
        conn, _ = self.response(headers={"Content-Length": str(len(data))}, body=data)
        url, digest = terrain._download(None, self.path)
        self.assertEqual(self.path.read_bytes(), data)
        self.assertEqual(url, "https://cdn.proj.org/us_nga_egm08_25.tif")
        self.assertEqual(digest, sha256(data).hexdigest())
        self.assertEqual(conn.urlopen.call_args.args, ("GET", "/us_nga_egm08_25.tif"))

    def test_transfer_limit_without_content_length(self):
        self.response(body=b"II*\x00" + b"x" * 10)
        with (patch.object(terrain, "_location", return_value=("cdn.proj.org", "/file.tif", 10)),
              self.assertRaises(ImageryError)):
            terrain.prepare_terrain(SITE, self.path, download=True)
        self.assertEqual(list(self.root.iterdir()), [])
