"""Exercise the shipped local lab via generated data and its ASGI routes."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
from spotlite.config import Settings
from spotlite.errors import ImageryError
from spotlite.lab.server import create_app
from spotlite.lab.synthetic import stage_synthetic


class SyntheticDemoTests(unittest.TestCase):
    def test_no_credentials_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)/"example"
            self.assertEqual(stage_synthetic(root)["assets"],15)
            state=json.loads((root/"manifest.json").read_text())
            self.assertTrue(state["demos"]["synthetic"])
            self.assertTrue(all(a["source"]=="Synthetic" for a in state["assets"]))
            with self.assertRaises(ImageryError): stage_synthetic(root)

    def test_local_processors_via_lab(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td)/"example"
            stage_synthetic(root)
            # Network calls during this exercise are bugs.
            with patch("requests.sessions.Session.request",side_effect=AssertionError("Unexpected network request")):
                with TestClient(create_app(root, Settings()),base_url="http://127.0.0.1:8797") as browser:
                    self.assertEqual(browser.get("/").status_code,200)
                    self.assertEqual(browser.get("/static/app.js").status_code,200)
                    state=browser.get("/api/state").json()
                    self.assertFalse(state["capabilities"]["archive_configured"])
                    demos=state["demos"]; frames=demos["animation"]
                    self.assertEqual(browser.get("/api/assets/archive-a/preview?size=256").status_code,200)
                    reg=demos["registration"]
                    jobs=[
                        ("quality",[demos["sr"]],{"max_band_shift":5}),
                        ("cloud_series",frames,{}),
                        ("chip",[demos["sr"]],{"window":[96,96,64,64]}),
                        ("registration",[reg["reference"],reg["moving"]],{"method":"translation","max_shift":24}),
                        ("registration",[reg["reference"],reg["affine"]],{"method":"affine","max_shift":24}),
                        ("mosaic",demos["mosaic"],{"method":"first"}),
                        ("mosaic",demos["mosaic"],{"method":"feather"}),
                        ("composite",demos["composite"],{"min_observations":2,"screen_clouds":False}),
                        ("temporal_change",demos["pad_change"],{"max_shift":24}),
                        ("registered_animation",frames,{"reference_index":1,"method":"translation","roi":[0,0,1,.35],"max_shift":24,"size":256}),
                        ("contact_sheet",frames,{"columns":3,"tile_size":128}),
                        ("sr",[demos["sr"]],{"method":"lanczos","scale":2}),
                        ("cog",[demos["sr"]],{}),
                    ]
                    for kind, inputs, options in jobs:
                        with self.subTest(kind=kind,options=options):
                            response=browser.post("/api/jobs",headers={"X-Spotlite-Lab":"1"},json=dict(kind=kind,inputs=inputs,options=options))
                            self.assertEqual(response.status_code,200,response.text)
                            jid=response.json()["id"]
                            deadline=time.monotonic()+40
                            while time.monotonic()<deadline:
                                job=browser.get("/api/jobs/"+jid).json()
                                if job["status"] in ("complete","failed"): break
                                time.sleep(.1)
                            self.assertEqual(job["status"],"complete",job)
                            data=job["result"]["data"]
                            if kind=="registration":
                                self.assertGreater(data["mean_absolute_before"],data["mean_absolute_after"])
                            if kind=="mosaic": self.assertAlmostEqual(data["coverage"],1)
                            for a in job["result"]["assets"]:
                                self.assertEqual(browser.get("/api/assets/"+a["id"]+"/download").status_code,200)
                                if a["kind"] in ("raster","image"):
                                    self.assertEqual(browser.get("/api/assets/"+a["id"]+"/preview?size=256").status_code,200)
