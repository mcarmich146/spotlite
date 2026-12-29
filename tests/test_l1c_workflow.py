"""Lab-to-archive contract, durable ordering and export with an offline Aleph double."""
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from fastapi.testclient import TestClient
import rasterio
from rasterio.io import MemoryFile

from spotlite import SatellogicClient
from spotlite.api.l1c_orders import CONFIRMATION, L1COrders, SKU
from spotlite.api.strips import discover_strips
from spotlite.errors import APIError
from spotlite.lab.server import create_app
from tests.test_l1c_delivery import package, row, zipped, SETTINGS, OUTCOME, URL, Response
from tests.test_strips import Archive, PERIOD, strip, VISUAL

HEADER = {"x-spotlite-lab": "1"}


class Provider:
    def __init__(self):
        self.archive = Archive(strip(1), strip(2, shift=.003), strip(3, shift=.006))
        self.orders = {}
        self.creates = 0
        self.ticks = {}
        self.lose_response = False
        self.delayed = True
        self.downloads = 0
        self.wait = False

    def request(self, method, url, **kw):
        path = urlsplit(url).path
        assert not kw["allow_redirects"]
        if path == "/v2/archive/search":
            query = kw["json"]
            if "bbox" in query and query["collections"] == ["quickview-visual-thumb"]:
                return Response({"type": "FeatureCollection", "links": [], "features": [item["quickview-visual-thumb"][0]
                                              for item in self.archive.captures.values()]})
            return Response(self.archive.api_json(method, path, contract="contract", json=query))
        if path == "/v2/orders" and method == "POST":
            self.creates += 1
            feature = deepcopy(kw["json"])
            key = f"{self.creates:06d}"
            feature["properties"].update(order_id=key, contract_id="contract", status="received")
            self.orders[key] = feature
            self.ticks[key] = 0
            if self.lose_response:
                return Response({}, 503)
            return Response(feature, 201)
        assert method == "GET"
        if path == "/v2/orders":
            params = dict(kw["params"])
            if "order_name" in params:
                matches = [r for r in self.orders.values() if r["properties"]["order_name"] == params["order_name"]]
            else:
                matches = [r for r in self.orders.values() if r["properties"]["parameters"].get(
                    "activity_outcome_id") == params["activity_outcome_id"]]
            return Response(dict(count=len(matches), features=matches))
        key = path.split("/")[3]
        order = self.orders[key]
        oid = order["properties"]["parameters"]["activity_outcome_id"]
        if path.endswith("/deliverables"):
            state = "PROCESSING" if self.delayed and self.ticks[key] == 2 else "DELIVERED"
            record = row(order=key, activity_outcome_id=oid, status=state,
                         assets={"delivery": {"href": URL.replace(OUTCOME, oid)}})
            return Response(dict(count=1, results=[record]))
        self.ticks[key] += 1
        order["properties"]["status"] = "in_progress" if self.wait or self.ticks[key] < 2 else "closed"
        return Response(order)

    def get(self, url, **kw):
        self.downloads += 1
        oid = next(o for o in self.archive.captures if o in url)
        return Response(zipped(package(outcome=oid)))

    def close(self):
        pass


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.provider = Provider()
        self.sdk = SatellogicClient(SETTINGS, session=self.provider)
        self.orders = L1COrders(self.sdk, self.root)
        self.review = discover_strips(self.sdk, **PERIOD)["candidates"]
        self.assertEqual(len(self.review), 3)
        self.assertTrue(all(r["eligible"] for r in self.review))
        self.enterContext(patch("requests.Session", return_value=self.provider))
        self.enterContext(patch("spotlite.lab.l1c._POLL_INTERVAL", .02))

    def submit(self):
        return self.orders.submit(self.review, confirmation=CONFIRMATION)

    def test_revalidation_and_confirm_before_any_order(self):
        with self.assertRaises(APIError):
            self.orders.submit(self.review)
        last = self.review[-1]["outcome_id"]
        props = self.provider.archive.captures[last][VISUAL][-1]["properties"]
        props["satl:strip_length_m"] = 13001
        with self.assertRaises((ValueError, APIError)):
            self.submit()
        del props["satl:strip_length_m"]
        props["gsd"] = .79
        with self.assertRaisesRegex(APIError, "eligibility changed"):
            self.submit()
        self.assertEqual(self.provider.creates, 0)

    def test_interrupt_prevents_later_submissions_and_allows_safe_resume(self):
        with self.assertRaisesRegex(APIError, "Stopped before"):
            self.orders.submit(self.review, confirmation=CONFIRMATION, stopped=lambda: self.provider.creates > 0)
        self.assertEqual(self.provider.creates, 1)
        self.assertIsNone(self.orders._receipt(self.review[1]["outcome_id"]))
        self.submit()
        self.assertEqual(self.provider.creates, 3)

    def test_existing_order_reused_after_lost_response_or_new_workspace(self):
        self.provider.lose_response = True
        with self.assertRaisesRegex(APIError, "not be confirmed"):
            self.submit()
        self.assertEqual(self.provider.creates, 1)
        self.provider.lose_response = False
        self.submit()
        self.assertEqual(self.provider.creates, 3)
        L1COrders(self.sdk, self.root / "fresh").submit(self.review, confirmation=CONFIRMATION)
        self.assertEqual(self.provider.creates, 3)
        for original, order in zip(self.review, self.provider.orders.values()):
            props = order["properties"]
            self.assertEqual(props["sku"], SKU)
            self.assertEqual(props["parameters"], {"activity_outcome_id": original["outcome_id"], "processing_level": "L1C"})
            self.assertEqual(order["geometry"], original["geometry"])

    def test_rejected_request_releases_intent_without_retrying(self):
        events = []
        with patch.object(self.sdk, "create_order", side_effect=APIError("bad request", 422)) as create:
            with self.assertRaisesRegex(APIError, "HTTP 422"):
                self.orders.submit(self.review, confirmation=CONFIRMATION, update=events.append)
            self.assertEqual(create.call_count, 1)
        self.assertEqual([event["status"] for event in events], ["unconfirmed", "failed"])
        self.assertIsNone(self.orders._receipt(self.review[0]["outcome_id"]))
        self.submit()
        self.assertEqual(self.provider.creates, 3)

    def test_unknown_level_or_conflict_cannot_trigger_new_submission(self):
        with patch.object(self.sdk, "create_order", side_effect=APIError("conflict", 409)) as create:
            with self.assertRaisesRegex(APIError, "not be confirmed"):
                self.submit()
            with self.assertRaisesRegex(APIError, "unconfirmed"):
                self.submit()
            self.assertEqual(create.call_count, 1)
        self.assertIsNotNone(self.orders._receipt(self.review[0]["outcome_id"]))
        for level in ("unknown", 5):
            with patch.object(self.sdk, "list_orders", return_value=[
                    dict(sku=SKU, parameters=dict(processing_level=level))]):
                with self.assertRaisesRegex(APIError, "processing level"):
                    self.submit()
        self.assertEqual(self.provider.creates, 0)

    def test_exact_name_reconciles_legacy_orders_missing_from_outcome_index(self):
        self.submit()
        for row in self.provider.orders.values():
            params = row["properties"]["parameters"]
            params["outcome_id"] = params.pop("activity_outcome_id")
        L1COrders(self.sdk, self.root/"legacy").submit(self.review, confirmation=CONFIRMATION)
        self.assertEqual(self.provider.creates, 3)
        params["outcome_id"] = self.review[0]["outcome_id"]
        with self.assertRaisesRegex(APIError, "does not match"):
            L1COrders(self.sdk, self.root/"mismatch").submit(self.review, confirmation=CONFIRMATION)
        self.assertEqual(self.provider.creates, 3)

    def test_preexisting_case_variant_reused(self):
        self.submit()
        for row in self.provider.orders.values():
            row["properties"]["parameters"]["processing_level"] = " l1c "
        L1COrders(self.sdk, self.root/"other").submit(self.review, confirmation=CONFIRMATION)
        self.assertEqual(self.provider.creates, 3)

    def test_ambiguous_post_no_automatic_replay(self):
        self.provider.lose_response = True
        with self.assertRaises(APIError):
            self.submit()
        self.provider.orders.clear()
        with self.assertRaisesRegex(APIError, "unconfirmed"):
            self.submit()
        self.assertEqual(self.provider.creates, 1)

    def test_wrong_geometry_latest_failure_and_identity_mismatch(self):
        self.submit()
        row1 = self.provider.orders["000001"]
        geometry = row1.pop("geometry")
        with self.assertRaises(APIError):
            self.submit()
        row1["geometry"] = geometry
        row1["properties"]["latest_event"] = {"type": "OrderFailed"}
        self.assertEqual(self.orders.check(self.review[0], self.root / "t")["status"], "failed")
        row1["properties"]["contract_id"] = "another"
        with self.assertRaises(APIError):
            self.orders.check(self.review[0], self.root / "t")
        self.assertEqual(self.provider.downloads, 0)

    def lab(self):
        app = create_app(self.root, SETTINGS)
        self.launch_key = app.state.l1c._launch_key
        return TestClient(app, base_url="http://127.0.0.1")

    def run_job(self, http, action, **data):
        response = http.post(f"/api/l1c/{action}", json=data, headers=HEADER)
        self.assertEqual(response.status_code, 200, response.text[:200])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            state = http.get("/api/l1c/state").json()
            if not state["busy"]:
                self.assertFalse(state["error"], state["error"])
                return state
            time.sleep(.01)
        self.fail("Local L1C job timed out")

    def payload(self, search):
        digests = {c["outcome_id"]: c["evidence_sha256"] for c in search["candidates"]}
        return dict(outcomes=search["selected"], confirmation=CONFIRMATION, access=self.launch_key,
                    evidence=[digests[x] for x in search["selected"]])

    def test_private_file_navigation_opens_only_the_static_lab_shell(self):
        navigation = {"sec-fetch-site": "cross-site", "sec-fetch-mode": "navigate",
                      "sec-fetch-dest": "document"}
        with self.lab() as http:
            for headers in (navigation, dict(navigation, origin="null")):
                page = http.get("/", headers=headers)
                self.assertEqual(page.status_code, 200)
                self.assertIn("/static/l1c.js", page.text)
                self.assertNotIn(self.launch_key, page.text)
                self.assertEqual(page.headers["x-frame-options"], "DENY")
                self.assertEqual(page.headers["cache-control"], "no-store")
                for path in ("/?action=submit", "/api/state", "/api/l1c/state", "/static/l1c.js"):
                    self.assertEqual(http.get(path, headers=headers).status_code, 403)
                for path in ("/", "/api/l1c/submit"):
                    self.assertEqual(http.post(path, headers={**headers, **HEADER}, json={}).status_code, 403)
            for change in ({"origin":"https://other.test"}, {"sec-fetch-dest":"iframe"},
                           {"sec-fetch-mode":"cors"}, {"host":"other.test"}):
                self.assertEqual(http.get("/", headers={**navigation, **change}).status_code, 403)
            self.assertEqual(http.get("/", headers={"sec-fetch-site":"cross-site"}).status_code, 403)
            self.assertEqual(http.get("/api/l1c/state", headers={"sec-fetch-site":"same-origin"}).status_code, 200)
            self.assertEqual(self.provider.creates, 0)

    def test_owner_only_launch_link_and_stale_review_after_restart(self):
        from spotlite.lab.order_access import private_launch
        with self.lab() as http:
            search = self.run_job(http, "search", **PERIOD)
            payload = self.payload(search)
            workspace = http.app.state.l1c
            self.assertNotIn(self.launch_key, json.dumps(search))
            self.assertNotIn(SETTINGS.contract_id, search["contract_ref"])
            with private_launch(workspace, 8798, show_l1c=True) as entry:
                self.assertEqual(entry.stat().st_mode & 0o777, 0o600)
                self.assertIn(f"http://127.0.0.1:8798/#l1c/open/{self.launch_key}", entry.read_text())
                self.assertNotIn(self.launch_key, workspace.state_file.read_text())
                self.assertNotIn(SETTINGS.contract_id, entry.read_text())
            self.assertFalse(entry.exists())
            for bad in ("", None, search["launch_id"], "0"*64):
                response = http.post("/api/l1c/submit", headers=HEADER, json=dict(payload,access=bad))
                self.assertEqual(response.status_code, 400)
                self.assertNotIn(self.launch_key, response.text)
        with self.lab() as restarted:
            self.assertNotEqual(self.launch_key, payload["access"])
            self.assertEqual(restarted.post("/api/l1c/submit", headers=HEADER, json=payload).status_code, 400)
            self.assertEqual(self.provider.creates, 0)
            self.assertFalse((self.root / "l1c" / "receipts.sqlite").exists())

    def test_stale_tab_and_unconfirmed_submission(self):
        with self.lab() as http:
            search = self.run_job(http, "search", **PERIOD)
            data = self.payload(search)
            data["evidence"][0] = "0"*64
            self.assertEqual(http.post("/api/l1c/submit", headers=HEADER, json=data).status_code, 400)
            self.assertEqual(self.provider.creates, 0)
            self.provider.lose_response = True
            http.post("/api/l1c/submit", headers=HEADER, json=self.payload(search))
            deadline = time.monotonic()+5
            while (state := http.get("/api/l1c/state").json())["busy"]:
                self.assertLess(time.monotonic(), deadline)
                time.sleep(.01)
            self.assertEqual(state["orders"][0]["status"], "unconfirmed")
            self.assertEqual(self.provider.creates, 1)
            self.provider.lose_response = False
            self.run_job(http, "submit", **self.payload(search))
            self.assertEqual(self.provider.creates, 3)

    def test_launcher_scan_is_read_only_and_reuses_prior_trio(self):
        from spotlite.lab.l1c import L1CWorkspace
        from spotlite.lab.store import LabStore
        report = dict(candidates=self.review, selected=[r["outcome_id"] for r in self.review],
                      overlap_km2=4., search_area=dict(label="Fixture", **PERIOD), scanned=[])
        with patch("spotlite.api.strips.discover_demo", return_value=report) as search:
            for _ in range(2):
                workspace = L1CWorkspace(LabStore(self.root), SETTINGS)
                self.addCleanup(workspace.close)
                workspace.start_demo_search()
                until = time.monotonic() + 5
                while workspace.state()["busy"]:
                    self.assertLess(time.monotonic(), until)
                    time.sleep(.01)
                self.assertIsNone(workspace.state()["error"])
                self.assertEqual(workspace.state()["selected"], report["selected"])
            self.assertEqual(search.call_count, 1)
        self.assertEqual(self.provider.creates, 0)

    def test_saved_shortlist_is_reverified_after_restart(self):
        from spotlite.lab.l1c import L1CWorkspace
        from spotlite.lab.store import LabStore
        with self.lab() as http:
            search = self.run_job(http, "search", **PERIOD)
        oid = search["selected"][0]
        self.provider.archive.captures[oid][VISUAL][0]["properties"]["eo:cloud_cover"] = 10
        w = L1CWorkspace(LabStore(self.root), SETTINGS)
        self.addCleanup(w.close)
        w.start_demo_search()
        until = time.monotonic()+5
        while w.state()["busy"]:
            self.assertLess(time.monotonic(), until)
            time.sleep(.01)
        self.assertIn("failed live verification", w.state()["error"])
        self.assertFalse(w.state()["selected"])
        self.assertEqual(self.provider.creates, 0)

    def test_parallel_process_does_not_overwrite_current_workspace(self):
        with self.lab() as first, self.lab() as stale:
            self.run_job(first, "search", **PERIOD)
            stale.post("/api/l1c/search", headers=HEADER, json=PERIOD)
            until = time.monotonic() + 5
            while (state := stale.get("/api/l1c/state").json())["busy"]:
                self.assertLess(time.monotonic(), until)
                time.sleep(.01)
            self.assertIn("Another Lab updated", state["error"])

    def test_demo_scan_skips_oversized_outcomes_and_stops_early(self):
        far = strip(4, width=.25)
        self.provider.archive.captures[far[0]] = {VISUAL: far[1], "quickview-visual-thumb": far[2]}
        with self.lab() as http, patch("spotlite.api.strips.DEMO_AREAS", [
                ("outside", (1,1,1.01,1.01)), ("valid", PERIOD["bbox"]), ("extra", PERIOD["bbox"]) ]):
            result = self.run_job(http, "scan", start=PERIOD["start"], end=PERIOD["end"])
            self.assertEqual(len(result["selected"]), 3)
            self.assertEqual(result["search_area"]["label"], "valid")
            self.assertEqual(len(result["scanned"]), 2)
            self.assertEqual(result["scanned"][-1]["checked"], 3)
            self.assertEqual(result["screened"], 4)
            self.assertNotIn(far[0], result["selected"])
            self.assertEqual(self.provider.creates, 0)

    def test_full_rest_workflow_and_restart(self):
        with self.lab() as http:
            search = self.run_job(http, "search", **PERIOD)
            self.assertNotIn("private-signature", json.dumps(search))
            self.assertEqual(len(search["selected"]), 3)
            self.assertEqual(self.provider.creates, 0)
            staged = self.run_job(http, "submit", **self.payload(search))
            self.assertEqual(self.provider.creates, 3)
            self.assertEqual(len(staged["sources"]), 3)
            self.assertEqual(self.provider.downloads, 3)
            self.assertEqual(set(self.provider.ticks.values()), {3})
        with self.lab() as http:
            self.run_job(http, "sync")
            self.assertEqual(self.provider.downloads, 3)
            prepared = self.run_job(http, "ortho", height=100, dem=None, resolution=.8)
            self.assertEqual(prepared["mode"], "archive")
            self.assertEqual(len(prepared["preview"]["layers"]), 3)
            self.assertTrue(prepared["preparation"]["rpc"])
            cut = {"type":"Polygon", "coordinates":[[[0,0],[.5,0],[.5,1],[0,1],[0,0]]]}
            result = self.run_job(http, "mosaic", method="seam", balance=True, gamma=1.0, feather_px=3,
                                  cutlines=[cut, None, None], preview=prepared["preview"]["image"])["result"]
            for key in ["image", "download", "metadata", "support"]:
                self.assertEqual(http.get(result[key]).status_code, 200)
            with MemoryFile(http.get(result["download"]).content) as mem, mem.open() as mosaic:
                self.assertEqual(mosaic.dtypes, ("uint8",)*3)
                self.assertTrue(mosaic.crs.is_projected)
            with MemoryFile(http.get(result["support"]).content) as mem, mem.open() as support:
                self.assertTrue({2,3}.issubset(set(support.read(1).flatten())))
            report = http.get(result["metadata"]).json()
            self.assertEqual(report["cutlines_normalized"][0], cut)
            self.assertIn("coordinates", report["cutlines_wgs84"][0])
            self.assertNotIn("signature", json.dumps(report))
            self.assertNotIn("contract", json.dumps(report))
            self.assertNotIn(self.launch_key, json.dumps(report))
            self.assertNotIn(self.launch_key, http.app.state.l1c.state_file.read_text())
            self.assertEqual(self.provider.creates, 3)
        with self.lab() as http:
            self.assertEqual(http.get("/api/l1c/state").json()["result"]["download"], result["download"])

    def test_registered_window_rehearsal_no_orders(self):
        import numpy as np
        from rasterio.transform import from_origin
        with self.lab() as http:
            state = self.run_job(http, "search", **PERIOD)
            store = http.app.state.store
            chips = []
            data = np.random.default_rng(59).integers(20, 217, (4, 256, 256), dtype="uint8")
            data[3] = 255
            folder = store.results/("a"*32)
            folder.mkdir()
            for i, c in enumerate(sorted(state["candidates"], key=lambda row: row["capture"])):
                oid = c["outcome_id"]
                tile = c["tile_ids"][0]
                f = folder / f"source-{i}.tif"
                with rasterio.open(f, "w", driver="GTiff", width=256, height=256, count=4,
                                   dtype="uint8", crs="EPSG:32611", transform=from_origin(390000,3735000,.8,.8)) as ds:
                    ds.write(np.roll(data,(i-1)*4,2))
                    ds.update_tags(COLLECTION="quickview-visual", ITEM_ID=tile, OUTCOME_ID=oid,
                                   PROCESSOR="bounded_remote_chip")
                chips.append(store.raster_asset(f"source-{i}",f,"Fixture",group="archive",item_id=tile,outcome=oid))
            store.add_result(folder,chips,{})
            ids = [c["id"] for c in reversed(chips)]
            self.assertEqual(http.post("/api/l1c/windows", headers=HEADER, json={"assets": [ids[0]]*3}).status_code, 400)
            aligned = self.run_job(http, "windows", assets=ids)
            self.assertEqual(aligned["mode"], "windows")
            self.assertFalse(aligned["preparation"]["rpc"])
            rows = aligned["preparation"]["registration"]
            self.assertEqual(rows[1]["method"], "anchor")
            self.assertGreater(rows[0]["after"], rows[0]["before"]+.5)
            self.assertAlmostEqual(rows[2]["dx"], -4, delta=.1)
            outcome = self.run_job(http, "mosaic", method="median", balance=False, gamma=1.0, feather_px=0,
                                   cutlines=[None]*3, preview=aligned["preview"]["image"])
            review = http.get(outcome["result"]["review"])
            self.assertEqual(review.status_code, 200)
            self.assertIn("attachment", review.headers["content-disposition"])
            self.assertIn("data:image/jpeg;base64,", review.text)
            self.assertNotIn(self.launch_key, review.text)
            self.assertNotIn(str(self.root), review.text)
            with MemoryFile(http.get(outcome["result"]["download"]).content) as mem, mem.open() as image:
                self.assertEqual(image.dtypes, ("uint8",)*3)
                self.assertTrue(np.allclose(image.read()[:,30:-30,30:-30], data[:3,30:-30,30:-30], atol=3))
            self.assertEqual(self.provider.creates, 0)

    def test_finish_requires_the_staged_trio_and_never_places_orders(self):
        import numpy as np
        from spotlite.lab.finish_l1c import finish
        from spotlite.errors import ImageryError

        def terrain(bounds, path, *, margin_m, download):
            self.assertTrue(download)
            with rasterio.open(path, "w", driver="GTiff", dtype="float32", count=1,
                               width=200, height=200, crs="EPSG:4326",
                               transform=rasterio.transform.from_origin(-118.01, 33.01, .0001, .0001)) as dst:
                dst.write(np.full((200, 200), 100., dtype="float32"), 1)

        # Vary both RPC sources consistently. Each strip has a unique northern
        # edge, eastern edge or western edge, plus a shared three-way overlap.
        from tests.test_l1c_delivery import RPC_MODEL, package as make_package
        offsets = [(-.00014, 0), (0, .00010), (.00014, 0)]

        def shifted_package(*, outcome):
            dx, dy = offsets[list(self.provider.archive.captures).index(outcome)]
            rpc = deepcopy(RPC_MODEL)
            rpc.long_off += dx
            rpc.lat_off += dy
            with patch("tests.test_l1c_delivery.RPC_MODEL", rpc):
                return make_package(outcome=outcome)

        with self.lab() as http, patch("spotlite.imagery.terrain.prepare_terrain", side_effect=terrain) as fetch, \
                patch(__name__ + ".package", side_effect=shifted_package):
            search = self.run_job(http, "search", **PERIOD)
            workspace = http.app.state.l1c
            ids = search["selected"]
            with self.assertRaises(ImageryError):
                finish(workspace, ids, download=True)
            self.assertEqual(self.provider.creates, 0)
            self.run_job(http, "submit", **self.payload(search))
            for outcomes, options in [(ids[::-1], {"download":True}), (ids, {}),
                                      (ids, {"dem":"unknown.tif"}), (ids, {"download":True,"resolution":.2})]:
                with self.assertRaises(ImageryError):
                    finish(workspace, outcomes, **options)
            fetch.assert_not_called()
            messages = []
            output = finish(workspace, ids, download=True, progress=messages.append)
            fetch.assert_called_once()
            self.assertTrue(any("Valid coverage" in msg for msg in messages))
            with rasterio.open(output) as ds:
                self.assertEqual(ds.dtypes, ("uint8",)*3)
                self.assertEqual(ds.res, (.8,.8))
            self.assertEqual(self.provider.creates, 3)
            self.assertEqual(self.provider.downloads, 3)
            self.assertEqual(workspace.model["preparation"]["ellipsoidal_dem"], workspace.model["terrain_file"])
            report = workspace.model["result"]["report"]
            self.assertGreater(min(report["selected_pixels_by_strip"]), 0)
            self.assertGreater(report["overlap_fraction"], 0)
            with rasterio.open(output.parent / "support.tif") as support:
                self.assertTrue({1, 2, 3}.issubset(set(np.unique(support.read(1)))))

    def test_terrain_is_opt_in_scoped_to_verified_batch_and_reused(self):
        def fake(bounds, path, *, margin_m, download):
            self.assertTrue(download)
            self.assertGreater(margin_m, 1000)
            self.assertEqual(len(bounds), 4)
            self.assertEqual(path.parent, self.root/"l1c"/"dem")
            path.write_bytes(b"offline terrain stub")

        with self.lab() as http, patch("spotlite.imagery.terrain.prepare_terrain", side_effect=fake) as terrain:
            for data in ({"download": False}, {"download": "yes"}, {"download": True},
                         {"download": True, "url": "https://example.org"}):
                self.assertEqual(http.post("/api/l1c/terrain", headers=HEADER, json=data).status_code, 400)
            search = self.run_job(http, "search", **PERIOD)
            self.run_job(http, "submit", **self.payload(search))
            terrain.assert_not_called()
            stored = self.run_job(http, "terrain", download=True)
            self.assertIn(stored["terrain_file"], stored["dems"])
            self.run_job(http, "terrain", download=True)
            terrain.assert_called_once()
            self.assertEqual(self.provider.creates, 3)

    def test_polling_retries_transient_reads_only_and_skips_verified_strips(self):
        from spotlite.errors import TransportError
        checks = {}
        original = L1COrders.check
        def check(orders, row, *args, **kwargs):
            oid = row["outcome_id"]
            checks[oid] = checks.get(oid, 0) + 1
            if oid == first and checks[oid] == 1:
                raise TransportError("Interrupted transfer.")
            if oid == first and checks[oid] == 2:
                raise APIError("Unavailable.", 503)
            return original(orders, row, *args, **kwargs)
        with self.lab() as http, patch.object(L1COrders, "check", check):
            search = self.run_job(http, "search", **PERIOD)
            first = search["selected"][0]
            state = self.run_job(http, "submit", **self.payload(search))
            self.assertEqual(sorted(checks.values()), [3, 3, 5])
            self.assertEqual(self.provider.creates, 3)
            self.assertEqual(self.provider.downloads, 3)
            self.assertTrue(all(row["status"]=="staged" for row in state["orders"]))

    def test_polling_exhaustion_is_bounded_for_each_capture(self):
        with self.lab() as http, patch.object(L1COrders, "check", side_effect=APIError("Unavailable.", 503)) as check:
            state = self.run_job(http, "search", **PERIOD)
            http.post("/api/l1c/submit", headers=HEADER, json=self.payload(state))
            until = time.monotonic()+5
            while (result := http.get("/api/l1c/state").json())["busy"]:
                self.assertLess(time.monotonic(), until)
                time.sleep(.01)
            self.assertIn("Unavailable", result["error"])
            self.assertEqual(check.call_count, 12)
            self.assertEqual(self.provider.creates, 3)
            self.assertEqual(self.provider.downloads, 0)

    def test_pause_does_not_cancel_or_resubmit(self):
        self.provider.wait = True
        with self.lab() as http:
            search = self.run_job(http, "search", **PERIOD)
            http.post("/api/l1c/submit", headers=HEADER, json=self.payload(search))
            until = time.monotonic() + 10
            while not http.get("/api/l1c/state").json()["polling"]:
                self.assertLess(time.monotonic(), until)
                time.sleep(.01)
            self.run_job(http, "pause")
        self.provider.wait = False
        with self.lab() as http:
            state = self.run_job(http, "sync")
            self.assertEqual(len(state["sources"]), 3)
            self.assertEqual(self.provider.creates, 3)

    def test_local_zip_import_and_explicit_height(self):
        with self.lab() as http:
            for oid in self.provider.archive.captures:
                (self.root / "l1c" / "inbox" / f"{oid}.zip").write_bytes(zipped(package(outcome=oid)))
            state = self.run_job(http, "local")
            self.assertEqual(state["mode"], "local")
            self.run_job(http, "ortho", height=0., dem=None, resolution=1.)
            self.assertEqual(self.provider.creates, 0)
            self.assertEqual(self.provider.downloads, 0)

    def test_loopback_storage_and_invalid_controls(self):
        with self.lab() as http:
            self.assertEqual(http.post("/api/l1c/sync", json={}).status_code, 403)
            self.assertEqual(http.get("/api/l1c/state", headers={"origin": "https://bad.test"}).status_code, 403)
            for action, data in [
                ("submit", dict(outcomes=["a","b","c"], confirmation=CONFIRMATION)),
                ("submit", dict(outcomes=list(self.provider.archive.captures), confirmation="yes")),
                ("submit", dict(outcomes=[], confirmation=CONFIRMATION, geometry={})),
                ("search", dict(PERIOD, bbox=[0,0,5,5])),
                ("ortho", dict(dem="../bad.tif", height=None, resolution=.8)),
                ("ortho", dict(dem=None, height=None, resolution=.8)),
                ("sync", dict(url="https://bad.test")),
            ]:
                self.assertEqual(http.post("/api/l1c/"+action, json=data, headers=HEADER).status_code, 400)
            self.assertEqual(http.get("/api/l1c/files/"+"a"*32+"/delivery.json").status_code, 400)
            self.assertEqual(self.provider.creates, 0)
