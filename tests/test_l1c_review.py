"""Offline review safety and common-grid display checks."""
from base64 import b64decode, b64encode
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np
from rasterio.io import MemoryFile
import rasterio
from rasterio.transform import from_origin

from spotlite.errors import ImageryError
from spotlite.lab.l1c_review import write_review


class WindowReview(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "output"
        self.grid = self.root / "grid"
        self.out.mkdir()
        self.grid.mkdir()
        self.store = SimpleNamespace(file=lambda key: self.root / (key + ".tif"))
        score = dict(method="translation", before=.41, after=.93, overlap=.83, dx=np.float64(-2.5),
                     dy=1.25, matrix=[12345678], token="private-token")
        self.state = dict(mode="windows", grid="grid", sources=[],
                          preparation=dict(registration=[score, dict(method="anchor"), score]))
        for i in range(3):
            key = f"private-key-{i}"
            self.state["sources"].append(dict(id=key, capture=f"2026-01-0{i+1}T13:21:49Z",
                                               label="</script><script>alert(1)</script>"))
            self.raster(self.store.file(key), dx=16 if i == 0 else 0)
            self.raster(self.grid / f"ortho-{i}-0.tif")
        self.raster(self.out / "mosaic.tif")
        ring = [[0, 0], [1, 0], [.5, .9], [0, 0]]
        self.options = dict(method="seam", balance=True, gamma=1, feather_px=32,
                            cutlines=[dict(type="Polygon", coordinates=[ring]), None, None])
        self.report = dict(coverage_fraction=.89, overlap_fraction=.57, bounds=[12345678],
                           warnings=["private-token"])

    @staticmethod
    def raster(path, dx=0):
        with rasterio.open(path, "w", driver="GTiff", count=3, width=64, height=48,
                           dtype="uint8", crs="EPSG:32614", transform=from_origin(631454+dx, 3546776, 1, 1)) as dst:
            dst.write(np.full((3, 48, 64), 164, dtype="uint8"))
            dst.update_tags(TOKEN="private-token")

    def export(self):
        return write_review(self.out, self.state, self.store, self.options, self.report)

    def test_private_self_contained_reference_grid(self):
        path = self.export()
        self.assertEqual(path, self.out / "review.html")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        html = path.read_text()
        for private in ("private-key", "private-token", "12345678", "631454", "3546776",
                        "alert(1)", "13:21:49", str(self.root), "/api/", "__REVIEW_DATA__"):
            self.assertNotIn(private, html)
        self.assertIn("connect-src 'none'", html)
        self.assertIn("<h1>Quickview capture review</h1>", html)
        script = html.split("<script>", 1)[1].split("</script>", 1)[0]
        self.assertIn("sha256-" + b64encode(sha256(script.encode()).digest()).decode(), html)
        data = json.loads(html.split('id="data">', 1)[1].split("</script>", 1)[0])
        self.assertEqual(len(data["frames"]), 3)
        a, b, _ = data["frames"]
        self.assertEqual(b["method"], "anchor")
        self.assertEqual(a["date"], "2026-01-01")
        self.assertEqual(a["qa"]["dx"], -2.5)
        self.assertEqual(a["line"], self.options["cutlines"][0]["coordinates"][0])
        self.assertEqual(data["overlap"], .57)
        for name in ("raw", "aligned"):
            prefix, encoded = a[name].split(",", 1)
            self.assertEqual(prefix, "data:image/jpeg;base64")
            raw=b64decode(encoded)
            self.assertNotIn(b"Exif\x00\x00",raw)
            with MemoryFile(raw) as file,file.open(driver="JPEG") as image:
                self.assertEqual((image.width,image.height), (64,48))
                # The original is shifted east and has no coverage at the west edge.
                self.assertEqual(image.read(1)[20,4] < 40, name == "raw")

    def test_demo_title_is_coarse_and_specific_to_the_reference_area(self):
        with patch("rasterio.warp.transform", return_value=([-101.523781], [32.205971])):
            html = self.export().read_text()
        self.assertIn("<h1>Big Spring, Texas</h1>", html)
        self.assertNotIn("-101.523781", html)
        self.assertNotIn("32.205971", html)

    def test_skip_other_modes(self):
        for mode in ("archive", "local", "demo"):
            self.assertIsNone(write_review(self.out, {"mode": mode}, None, None, None))
        self.assertFalse((self.out / "review.html").exists())

    def test_rejects_geographic_cutlines_and_unsafe_grid(self):
        self.options["cutlines"][0]["coordinates"][0][1] = [-100, 32]
        with self.assertRaises(ImageryError):
            self.export()
        self.state["grid"] = "../outside"
        with self.assertRaises(ImageryError):
            self.export()
        self.assertFalse((self.out / "review.html").exists())

    def test_failed_replace_preserves_previous_review_and_cleans_temp(self):
        old = self.out / "review.html"
        old.write_text("previous")
        with patch("spotlite.lab.l1c_review.os.replace", side_effect=OSError):
            with self.assertRaises(OSError):
                self.export()
        self.assertEqual(old.read_text(), "previous")
        self.assertEqual(sorted(p.name for p in self.out.iterdir()), ["mosaic.tif", "review.html"])
