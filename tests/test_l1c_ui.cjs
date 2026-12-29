// Run offline with node --test tests/test_l1c_ui.cjs. No network or DOM.
"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const {matchingChips, cachedThumbnail, orderRequest, canSearch, parseDates, parseSearch, buildTerrain, commonGrid, editorState, buildMosaic} =
  require("../spotlite/lab/static/l1c.js");

const confirmation = "ORDER 3 L1C STRIPS";
const ids = ["a", "b", "c"];
const selected = new Set(ids);
function archive() {
  return {
    configured: true, orders: [],
    candidates: ids.map((id, i) => ({
      outcome_id: id, capture: "2026-02-0" + (i + 1) + "T12:00:00Z", eligible: true,
      length_km: 13, cloud_percent: 0, max_gsd: .8, evidence_sha256: id.repeat(64)
    })).reverse()
  };
}

test("commercial request requires an exact confirmation and three reviewed UTC dates", () => {
  const s = archive();
  assert.equal(orderRequest(s, selected, ""), null);
  assert.equal(orderRequest(s, selected, confirmation + " "), null);
  assert.equal(orderRequest(s, new Set(["a", "b"]), confirmation), null);
  assert.equal(orderRequest({...s, busy: true}, selected, confirmation), null);
  assert.equal(orderRequest({...s, configured: false}, selected, confirmation), null);
  assert.deepEqual(orderRequest(s, selected, confirmation), {
    confirmation, outcomes: ids, evidence: ids.map(id => id.repeat(64))
  });
  for (const invalid of [
    {capture: "2026-02-02T18:30:00Z"}, {capture: "invalid"}, {outcome_id: "b"}, {eligible: false},
    {cloud_percent: .01}, {cloud_percent: null}, {length_km: 13.001}, {length_km: 0},
    {max_gsd: .8001}, {max_gsd: null}, {reasons: ["unverified"]}, {evidence_sha256: "missing"}
  ]) {
    const a = archive();
    Object.assign(a.candidates[0], invalid);
    assert.equal(orderRequest(a, selected, confirmation), null, JSON.stringify(invalid));
  }
});

test("incomplete batches can only resume the same outcomes and ambiguous submissions require sync", () => {
  const s = archive();
  s.orders = ids.map((outcome, i) => ({outcome, status: i === 0 ? "processing" : "unsubmitted"}));
  assert.ok(orderRequest(s, selected, confirmation));
  s.orders[0].outcome = "another";
  assert.equal(orderRequest(s, selected, confirmation), null);
  s.orders[0] = {outcome: "a", status: "unconfirmed"};
  assert.equal(orderRequest(s, selected, confirmation), null);
  s.orders = [{outcome: "previous", status: "failed"}, {outcome: "old", status: "staged"}];
  assert.ok(orderRequest(s, selected, confirmation));
});

test("area and date limits are checked before starting discovery", () => {
  const search = {bbox: "-101.51, 32.19, -101.49, 32.21", start: "2025-01-01", end: "2026-12-20"};
  assert.deepEqual(parseSearch(search).bbox, [-101.51, 32.19, -101.49, 32.21]);
  for (const bbox of ["0,,.1,.1", "1,0,0,.2", "0,0,.6,.5", "0,91,.2,91.2", "179.9,0,180.1,.1"]) {
    assert.throws(() => parseSearch({...search, bbox}));
  }
  assert.throws(() => parseSearch({...search, start: "2020-01-01"}));
  assert.throws(() => parseSearch({...search, start: "2027-01-01"}));
});

test("demo scan transmits dates only and preserves unresolved order evidence", () => {
  const s = archive();
  assert.ok(canSearch(s));
  const dates = {start: "2026-01-01", end: "2026-02-28"};
  assert.deepEqual(parseDates({...dates, bbox: "unused", confirmation}), dates);
  assert.throws(() => parseDates({...dates, end: ""}));
  s.orders = [{status: "unsubmitted"}, {status: "processing"}];
  assert.equal(canSearch(s), false);
  s.orders = [{status: "unconfirmed"}];
  assert.equal(canSearch(s), false);
  s.orders = [{status: "failed"}, {status: "staged"}, {status: "unsubmitted"}];
  assert.ok(canSearch(s));
});

test("review uses a matching local thumbnail covering the entire strip", () => {
  const c = {outcome_id: "abc", footprint: {coordinates: [[[1,1],[2,1],[2,2],[1,1]]]}};
  const a = {group: "archive", processor: "bounded_remote_chip", item_id: "ABC_QUICKVIEW_VISUAL_THUMBNAIL",
    outcome: "abc", pixel_size: [20,20], wgs84_bbox: [.9,.9,2.1,2.1], id:"test"};
  assert.equal(cachedThumbnail(c,[a]),"test");
  for (const change of [{outcome:"other"}, {pixel_size:[1,1]}, {wgs84_bbox:[1,1,1.5,2]}, {group:"import"}]) {
    assert.equal(cachedThumbnail(c,[{...a,...change}]),null);
  }
});

test("terrain requires an explicit known ellipsoid height or listed DEM", () => {
  const t = {mode: "height", height: "", resolution: ".8", dem: "d.tif"};
  assert.equal(buildTerrain(t, []), null);
  assert.deepEqual(buildTerrain({...t, height: "0"}, []), {dem: null, height: 0, resolution: .8});
  assert.equal(buildTerrain({...t, height: "-1001"}, []), null);
  assert.equal(buildTerrain({...t, mode: "dem"}, []), null);
  assert.deepEqual(buildTerrain({...t, mode: "dem"}, ["d.tif"]), {dem: "d.tif", height: null, resolution: .8});
  assert.equal(buildTerrain({...t, height: "30", resolution: "5.1"}, []), null);
});

function sourceGrid() {
  return {
    sources: ids.map(id => ({id})),
    preview: {image: "/api/l1c/files/abc/overview.png", width: 800, height: 400,
      crs: "EPSG:3857", bounds: [30, 10, 90, 40], layers: ids.map(id => ({id}))}
  };
}

test("cursor maps through the top-left grid edge and source order must match the preview", () => {
  const s = sourceGrid(), grid = commonGrid(s);
  assert.deepEqual(grid.projected([0, 0]), [30, 40]);
  assert.deepEqual(grid.projected([1, 1]), [90, 10]);
  assert.deepEqual(grid.projected([.5, .5]), [60, 25]);
  s.preview.layers.reverse();
  assert.throws(() => commonGrid(s));
});

test("saved inclusion polygons and blend settings roundtrip without appending extra vertices", () => {
  const s = sourceGrid();
  const cutlines = [null, {type: "Polygon", coordinates: [[[0,0],[1,0],[.5,.5],[0,0]]]}, null];
  const settings = {method: "first", feather_px: 18, balance: false, gamma: 1.3};
  s.result = {cutlines, settings};
  const e = editorState(s);
  assert.equal(e.rings[1].length, 3);
  assert.deepEqual(buildMosaic(e), {...settings, preview: s.preview.image, cutlines});
  e.blend.feather = "257";
  assert.equal(buildMosaic(e), null);
  e.blend.method = "median";
  assert.equal(buildMosaic(e).feather_px, 0);
  e.rings[0] = [[0,0],[1,1]];
  assert.equal(buildMosaic(e), null);
  e.rings[0].push([.5,1.001]);
  assert.equal(buildMosaic(e), null);
});

test("matching archive windows must belong to the selected outcomes and same grid", () => {
  const rows = ids.map(oid => ({outcome_id: oid, tile_ids:[oid+"_MS_14N_262_3566_1_10_0",oid+"_MS_14N_264_3566_1_10_0"]}));
  const a = rows.map(r => ({id:r.outcome_id, outcome:r.outcome_id, group:"archive", processor:"bounded_remote_chip",
     width: 1000, height: 1000, item_id:r.tile_ids[0]}));
  assert.deepEqual(matchingChips(rows, a), ids);
  assert.equal(matchingChips(rows, a.slice(1)), null);
  a[1].item_id = rows[1].tile_ids[1];
  assert.equal(matchingChips(rows, a), null);
});
