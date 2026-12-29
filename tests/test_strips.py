"""Synthetic, offline STAC pages. No credentials, download or order endpoints."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
import unittest
from uuid import UUID

from shapely.geometry import box, mapping, shape

from spotlite.api.client import SatellogicClient
from spotlite.api.strips import discover_strips, inspect_strip, validate_trio
from spotlite.errors import APIError, IncompleteSearch, TransportError


VISUAL = "quickview-visual"
PREVIEW = "quickview-visual-thumb"
AOI = (-118.224, 33.7433, -118.2114, 33.7545)
PERIOD = dict(start="2026-01-01", end="2026-01-31", bbox=AOI)
SECRET = "private-signature"


def geo(polygon):
    return json.loads(json.dumps(mapping(polygon)))


def strip(index=1, day=None, *, shift=0, width=.04, height=.018):
    oid = str(UUID(int=index))
    instant = datetime(2026, 1, day or index, 13, tzinfo=timezone.utc)
    x, y = -118.24 + shift, 33.74

    def feature(name, polygon, delta=0, collection=VISUAL):
        props = {"satl:outcome_id": oid, "datetime": (instant + timedelta(seconds=delta)).isoformat(),
                 "gsd": .8 if collection == VISUAL else 20, "eo:cloud_cover": 0,
                 "satl:valid_pixel": 100}
        return {"type": "Feature", "id": f"{oid}-{name}", "geometry": geo(polygon),
                "collection": collection, "properties": props,
                "assets": {"analytic": {"href": f"https://assets.test/tif?sig={SECRET}"}}}

    middle = x + width/2
    return (oid, [feature("left", box(x, y, middle, y + height), -2),
                  feature("right", box(middle, y, x + width, y + height), 1)],
            [feature("scene", box(x, y, x + width, y + height), collection=PREVIEW)])


def page(rows, **kw):
    return {"type": "FeatureCollection", "features": rows, "links": [], **kw}


def timed_strip(index=1, *, width=.132, clock=lambda x, y: x / 4):
    oid, templates, previews = strip(index, width=width, height=.064)
    instant = datetime.fromisoformat(previews[0]["properties"]["datetime"])
    west, south, east, north = shape(previews[0]["geometry"]).bounds
    xs = [west + i * (east - west) / 6 for i in range(7)]
    ys = [south + i * (north - south) / 4 for i in range(5)]
    tiles = []
    for x in range(6):
        for y in range(4):
            tile = deepcopy(templates[0])
            tile["id"] = f"{oid}-{x}-{y}"
            tile["geometry"] = geo(box(xs[x], ys[y], xs[x+1], ys[y+1]))
            tile["properties"]["datetime"] = (instant + timedelta(seconds=clock(x, y))).isoformat()
            tiles.append(tile)
    return oid, tiles, previews


class Archive(SatellogicClient):
    """Exercise the client parser and pagination, replacing only its HTTP transport."""

    def __init__(self, *captures, pages=None):
        self._transport = SimpleNamespace(api_json=self.api_json)
        self.captures = {oid: {VISUAL: tiles, PREVIEW: preview} for oid, tiles, preview in captures}
        self.calls = []
        self.pages = pages

    def api_json(self, method, path, *, contract, json):
        assert method == "POST" and path == "/v2/archive/search"
        self.calls.append((contract, deepcopy(json)))
        if self.pages is not None:
            return self.pages.pop(0)
        if "bbox" in json:
            # Only a subset of product tiles was visible in the discovery AOI.
            assert json["collections"] == [VISUAL]
            return page([capture[VISUAL][0] for capture in self.captures.values()])
        assert not {"bbox", "intersects", "datetime", "ids"} & json.keys()
        assert json["filter"]["args"][0]["property"] == "satl:outcome_id"
        oid = json["filter"]["args"][1]
        return page(self.captures[oid][json["collections"][0]])


class StripTests(unittest.TestCase):
    def test_discovery_rechecks_all_tiles_and_preview_by_outcome(self):
        captures = [strip(1), strip(2, shift=-.008), strip(3, shift=.009)]
        api = Archive(*captures)
        events = []
        report = discover_strips(api, contract="demo", progress=events.append, **PERIOD)
        self.assertEqual(report["selected"], [s[0] for s in captures])
        self.assertGreater(report["overlap_km2"], 3)
        self.assertAlmostEqual(report["overlap_km2"], validate_trio(report["candidates"]), places=5)
        self.assertEqual(len(events), 4)
        self.assertEqual([contract for contract, _ in api.calls], ["demo"] * 7)
        self.assertEqual([q["collections"][0] for _, q in api.calls], [VISUAL] + [VISUAL, PREVIEW] * 3)
        self.assertNotIn(SECRET, json.dumps(report))
        for result in report["candidates"]:
            self.assertTrue(result["eligible"], result)
            self.assertEqual(result["max_gsd"], .8)
            self.assertEqual(result["item_count"], 2)
            self.assertGreater(result["length_km"], 3.7)
            self.assertLess(result["length_km"], 5)
            self.assertGreater(result["area_km2"], 7)
            self.assertEqual(len(result["evidence_sha256"]), 64)
            self.assertTrue(shape(result["geometry"]).covers(shape(result["footprint"])))

    def test_strip_width_is_not_added_to_along_track_length(self):
        # About 12.2 x 7.1 km. The diagonal exceeds 13 km, but the strip does not.
        oid, tiles, previews = timed_strip()
        report = inspect_strip(Archive((oid, tiles, previews)), oid)
        self.assertTrue(report["eligible"], report)
        self.assertGreater(report["diagonal_km"], 13)
        self.assertLess(report["length_km"], 12.5)
        self.assertEqual(report["length_margin_m"], 200)
        self.assertGreaterEqual(report["length_km"], report["long_axis_km"]+.2-1e-8)
        self.assertEqual(report["length_method"], "along-track")
        self.assertGreater(report["timing_r2"], .99)
        self.assertEqual(report["timed_tiles"], 24)
        oid, tiles, previews = timed_strip(width=.141)
        self.assertFalse(inspect_strip(Archive((oid, tiles, previews)), oid)["eligible"])

    def test_long_diagonal_requires_independent_reliable_timing(self):
        for capture in (strip(width=.132, height=.064), timed_strip(clock=lambda x, y: 0),
                        timed_strip(clock=lambda x, y: (x + y) % 2),
                        timed_strip(clock=lambda x, y: x + .5 * y)):
            result = inspect_strip(Archive(capture), capture[0])
            self.assertFalse(result["eligible"], result)
            self.assertIn("tim", " ".join(result["reasons"]))
        archive = Archive(*(timed_strip(i) for i in range(1, 4)))
        reviewed = [inspect_strip(archive, oid) for oid in archive.captures]
        self.assertGreater(validate_trio(reviewed), 0)
        del reviewed[0]["timing_r2"]
        with self.assertRaisesRegex(ValueError, "timing"):
            validate_trio(reviewed)

    def test_recheck_ambiguous_returned_limit_requires_stable_inventory(self):
        oid, tiles, previews = strip()
        final = page(tiles, context={"limit": 2, "returned": 2})
        archive = Archive(pages=[final, final, page(previews)])
        self.assertTrue(inspect_strip(archive, oid)["eligible"])
        self.assertEqual([q["limit"] for _, q in archive.calls], [100, 97, 100])
        bad = Archive(pages=[final, page(tiles[:1]), page(previews)])
        self.assertFalse(inspect_strip(bad, oid)["eligible"])

    def test_missing_or_ambiguous_product_quality(self):
        for field, value, reason in (("gsd", .80001, "0.8"), ("gsd", None, "Unknown"),
                                     ("eo:cloud_cover", .0001, "0%"),
                                     ("eo:cloud_cover", 999, "Unknown"),
                                     ("satl:valid_pixel", 0, "empty"),
                                     ("satl:strip_length_km", 13.001, "13 km"),
                                     ("satl:capture_length_m", 13000.1, "13 km"),
                                     ("satl:strip_length", 9, "Ambiguous"),
                                     ("datetime", "2026-01-02T13:00Z", "timestamp")):
            with self.subTest(field=field, value=value):
                oid, tiles, preview = strip()
                tiles[1]["properties"][field] = value
                report = discover_strips(Archive((oid, tiles, preview)), **PERIOD)
                self.assertEqual(report["selected"], [])
                result = report["candidates"][0]
                self.assertFalse(result["eligible"])
                self.assertIsNone(result["geometry"])
                self.assertIn(reason, " ".join(result["reasons"]))

    def test_rejects_missing_or_uncertain_scene(self):
        oid, tiles, previews = strip()
        cloudy, unknown, wrong_scale = (deepcopy(previews) for _ in range(3))
        cloudy[0]["properties"]["eo:cloud_cover"] = .1
        unknown[0]["properties"]["eo:cloud_cover"] = 999
        wrong_scale[0]["properties"]["gsd"] = 40
        for scene in ([], previews * 2, cloudy, unknown, wrong_scale):
            with self.subTest(scene_count=len(scene)):
                result = inspect_strip(Archive((oid, tiles, scene)), oid)
                self.assertFalse(result["eligible"])
                self.assertTrue(result["reasons"])
                self.assertIsNone(result["geometry"])

    def test_conservative_length_and_area(self):
        # At this latitude .14° plus two 100 m edge allowances exceeds 13 km.
        for capture in (strip(width=.14), strip(width=.4), strip(height=.005)):
            with self.subTest(width=shape(capture[2][0]["geometry"]).bounds):
                result = inspect_strip(Archive(capture), capture[0])
                self.assertFalse(result["eligible"])
                self.assertTrue(result["length_km"] > 13 or result["area_km2"] < 4)
        oid, tiles, preview = strip()
        preview[0]["properties"]["satl:strip_length_m"] = 13_000
        result = inspect_strip(Archive((oid, tiles, preview)), oid)
        self.assertTrue(result["eligible"])
        self.assertEqual(result["length_km"], 13)

    def test_untrimmed_edge_tile_and_partial_capture(self):
        oid, tiles, previews = strip()
        previews[0]["geometry"] = geo(box(-118.24, 33.74, -118.21, 33.758))
        # Right tile half inside the footprint. All-valid contradicts the preview.
        self.assertFalse(inspect_strip(Archive((oid, tiles, previews)), oid)["eligible"])
        tiles[1]["properties"]["satl:valid_pixel"] = 50
        report = inspect_strip(Archive((oid, tiles, previews)), oid)
        self.assertTrue(report["eligible"], report)
        self.assertGreater(report["tile_envelope_km"][0], report["long_axis_km"])
        # Missing an edge tile must not shorten the extent.
        self.assertFalse(inspect_strip(Archive((oid, tiles[:1], previews)), oid)["eligible"])

    def test_invalid_geometry_and_mismatch_rejected(self):
        oid, tiles, previews = strip()
        for geom in (None, geo(box(-117, 33, -116.9, 33.1)), geo(box(-179, 10, 179, 11)),
                     {"type": "Polygon", "coordinates": [[[0, 0], [1, 0], [0, 1], [1, 1], [0, 0]]]}):
            with self.subTest(geometry=geom):
                tiles[1]["geometry"] = geom
                self.assertFalse(inspect_strip(Archive((oid, tiles, previews)), oid)["eligible"])
        oid, tiles, previews = strip()
        tiles[1]["properties"]["satl:outcome_id"] = str(UUID(int=8))
        self.assertFalse(inspect_strip(Archive((oid, tiles, previews)), oid)["eligible"])

    def test_reject_disjoint_or_same_day_and_do_not_pad_shortlists(self):
        for capture in (strip(3, day=2), strip(3, shift=.08)):
            report = discover_strips(Archive(strip(1), strip(2), capture), **PERIOD)
            self.assertEqual(report["selected"], [])
            with self.assertRaises(ValueError):
                validate_trio(report["candidates"])
        report = discover_strips(Archive(strip(1), strip(2), strip(3)), max_outcomes=2, **PERIOD)
        self.assertEqual(report["total_outcomes"], 3)
        self.assertTrue(report["truncated"])
        self.assertEqual(report["selected"], [])

    def test_nonoverlapping_pair_and_tampered_order_polygon(self):
        captures = [strip(1), strip(2), strip(3, shift=.06)]
        archive = Archive(*captures)
        checked = [inspect_strip(archive, c[0]) for c in captures]
        with self.assertRaisesRegex(ValueError, "overlap"):
            validate_trio(checked)
        checked[2] = inspect_strip(Archive(strip(3)), captures[2][0])
        checked[1]["geometry"] = geo(box(*AOI))
        with self.assertRaisesRegex(ValueError, "geometry"):
            validate_trio(checked)

    def test_utc_dates_and_complementary_strip_selection(self):
        shifted = strip(4, shift=.014)
        report = discover_strips(Archive(strip(1), strip(2), strip(3), shifted), **PERIOD)
        self.assertIn(shifted[0], report["selected"])
        rows = report["candidates"][-3:]
        rows[0]["capture"] = "2026-01-03T00:30:00+03:00"  # Jan 2 in UTC
        with self.assertRaisesRegex(ValueError, "UTC"):
            validate_trio(rows)

    def test_search_tile_must_also_be_present_in_whole_capture(self):
        oid, tiles, preview = strip()
        stale = {**tiles[0], "id": "missing-tile"}
        report = discover_strips(Archive(pages=[page([stale]), page(tiles), page(preview)]), **PERIOD)
        self.assertFalse(report["candidates"][0]["eligible"])
        self.assertIn("missing", report["candidates"][0]["reasons"][0])

    def test_rejects_holes_and_too_many_order_vertices(self):
        oid, tiles, preview = strip()
        outline = shape(preview[0]["geometry"])
        for polygon in (outline.difference(box(*AOI)), outline.centroid.buffer(.007, quad_segs=130)):
            with self.subTest(polygon=polygon.geom_type):
                preview[0]["geometry"] = geo(polygon)
                result = inspect_strip(Archive((oid, tiles, preview)), oid)
                self.assertFalse(result["eligible"])
                self.assertTrue(any("500" in r or "hole" in r for r in result["reasons"]))

    def test_respects_context_and_cursor_preserves_outcome(self):
        oid, tiles, preview = strip()
        link = {"rel": "next", "href": "https://not-an-endpoint.test", "body": {"token": "page-2"}}
        pages = [page(tiles[:1], links=[link], numberMatched=2, numberReturned=1),
                 page(tiles[1:], context={"matched": 2, "returned": 1}), page(preview)]
        archive = Archive(pages=pages)
        result = inspect_strip(archive, oid)
        self.assertTrue(result["eligible"], result)
        self.assertEqual(archive.calls[0][1]["filter"], archive.calls[1][1]["filter"])
        tiles.reverse()
        tiles[0]["assets"]["analytic"]["href"] = "https://another.test/"
        self.assertEqual(result["evidence_sha256"],
                         inspect_strip(Archive((oid, tiles, preview)), oid)["evidence_sha256"])

    def test_rejects_truncated_ambiguous_and_duplicate_pages(self):
        oid, tiles, preview = strip()
        link = {"rel": "next", "body": {"token": "p2"}}
        for pages in ([page(tiles, numberMatched=3)],
                      [page(tiles, numberReturned=1)],
                      [page(tiles, context={"matched": 3})],
                      [page(tiles, context={"limit": 2})],
                      [page(tiles, context={"returned": True})],
                      [page(tiles, context=[])],
                      [{"features": tiles}],
                      [page(tiles, next="unexpected")],
                      [page(tiles, links=[{"rel": "next", "body": {"fields": ["id"]}}])],
                      [page(tiles, links=[{"rel": "next", "body": {"bbox": list(AOI)}}])],
                      [page(tiles, links=[link]), page(tiles)],
                      [page(tiles[:1], numberMatched=3, links=[link]), page(tiles[1:], numberMatched=2)],
                      [page(tiles[:1], numberMatched=3, links=[link]), page(tiles[1:])]):
            with self.subTest(page_count=len(pages)):
                with self.assertRaises(IncompleteSearch):
                    Archive(pages=deepcopy(pages)).outcome(oid, strict=True)
                result = inspect_strip(Archive(pages=pages + [page(preview)]), oid)
                self.assertFalse(result["eligible"])
                self.assertIn("catalogue pages", result["reasons"][0])

    def test_lost_connection_is_not_a_rejected_capture(self):
        archive = Archive()

        def offline(*args, **kwargs):
            raise TransportError("Network request failed.")

        archive._transport.api_json = offline
        with self.assertRaises(TransportError):
            inspect_strip(archive, str(UUID(int=4)))

    def test_http_errors_are_not_misreported_as_absent_imagery(self):
        archive = Archive()
        def forbidden(*args, **kwargs):
            raise APIError("Access denied", 403)
        archive._transport.api_json = forbidden
        with self.assertRaises(APIError):
            inspect_strip(archive, str(UUID(int=4)))
