"""Read-only whole-capture checks for the L1C mosaic demo. No order or asset requests."""
from hashlib import sha256
from itertools import combinations
import json
from math import ceil, dist

from .catalog import identifier, number, timestamp
from ..errors import APIError, IncompleteSearch, TransportError

_VISUAL = "quickview-visual"
_PREVIEW = "quickview-visual-thumb"
# Use a stricter two-pixel tolerance for tile consistency. A simplified
# catalogue polygon can differ from the actual preview mask by more than
# four 20 m pixels at a corner. Reserve five at each end for length only.
_EDGE_M = 40
_LENGTH_MARGIN_M = 100
_MAX_LENGTH_M = 13_000
_MAX_GSD = .8
_MIN_TIMING_R2 = .98
_MIN_TIMED_TILES = 8


class _Rejected(ValueError):
    """Only locally authored reasons may be included in a report."""


def _polygon(geometry):
    from shapely.geometry import shape
    if not isinstance(geometry, dict) or geometry.get("type") != "Polygon":
        raise _Rejected("A single complete strip polygon is required.")
    try:
        ring = geometry["coordinates"][0]
        if ring[0] != ring[-1]:
            raise ValueError()
        polygon = shape(geometry)
    except (KeyError, IndexError, ValueError, TypeError):
        raise _Rejected("Malformed strip boundary.") from None
    if polygon.is_empty or not polygon.is_valid or polygon.interiors:
        raise _Rejected("Strip coverage contains a gap, hole or invalid boundary.")
    west, south, east, north = polygon.bounds
    if not (-180 <= west < east <= 180 and -85 <= south < north <= 85 and east - west < 5):
        raise _Rejected("Cannot verify a polar, antimeridian or invalid footprint.")
    return polygon


def _metric(geometry, origin):
    """Local ellipsoidal azimuthal equidistant coordinates, in metres."""
    from rasterio.warp import transform
    import shapely
    if geometry.length > 100:
        raise _Rejected("Footprint too extensive to verify at preview resolution.")
    crs = f"+proj=aeqd +lat_0={origin.y} +lon_0={origin.x} +ellps=WGS84 +units=m +no_defs"
    # Project intermediate points on long WGS84 edges, not just corners.
    return shapely.transform(shapely.segmentize(geometry, .005),
                             lambda x, y: transform("EPSG:4326", crs, x, y), interleaved=False)


def _dimensions(polygon):
    coords = list(polygon.minimum_rotated_rectangle.exterior.coords)
    return sorted((dist(coords[0], coords[1]), dist(coords[1], coords[2])), reverse=True)


def _order_outline(outline, hints, result):
    """Enclose every valid pixel without holes, and bound the longest ground span."""
    from scipy.spatial.distance import pdist
    from shapely import get_coordinates
    from shapely.geometry.polygon import orient

    order = orient(outline.convex_hull)
    if len(order.exterior.coords) > 500:
        raise _Rejected("Full strip exceeds the archive's 500 vertex limit.")
    projected = _metric(order, outline.centroid)
    length, width = _dimensions(projected)
    # A rectangular strip's length runs along track. The diagonal also
    # includes the across-track swath, so use the larger of the enclosing
    # long axis and actual edge lengths for regular elongated quadrilaterals.
    # Fall back to maximum point separation for uncertain orientations.
    coords = get_coordinates(projected.convex_hull)
    diagonal = pdist(coords).max() if len(coords) <= 1024 else dist((0, 0), (length, width))
    corners = list(order.exterior.coords)
    regular = (len(corners) == 5 and length >= 1.35 * width and
               projected.area >= .93 * length * width)
    span = diagonal
    if regular:
        from shapely.geometry import MultiPoint
        vertices = get_coordinates(_metric(MultiPoint(corners), outline.centroid))
        edges = [dist(a, b) for a, b in zip(vertices, vertices[1:])]
        span = max(length, *edges)
    limit = ceil(max([span + 2 * _LENGTH_MARGIN_M, *hints]))
    result.update(length_km=limit / 1000, long_axis_km=length / 1000, width_km=width / 1000,
                  length_margin_m=2 * _LENGTH_MARGIN_M,
                  diagonal_km=diagonal / 1000, area_km2=projected.area / 1e6,
                  length_method="along-track" if regular else "maximum span")
    if limit > _MAX_LENGTH_M:
        raise _Rejected("Full capture exceeds the 13 km safety limit.")
    if projected.area < 4e6:
        raise _Rejected("Full strip is below the 4 km² archive order minimum.")
    return order


def _needs_timing(result):
    return result["diagonal_km"] * 1000 + 2 * _LENGTH_MARGIN_M > _MAX_LENGTH_M


def _measure(footprint, tiles, hints, result):
    """Validate coverage and return a single enclosing archive order polygon."""
    from shapely import union_all
    from shapely.geometry import mapping

    # A discovery search can hit a padded corner of a 2 km grid cell.
    # Only the unrestricted preview's valid footprint describes the full scene.
    outline = _polygon(footprint.geometry)
    order = _order_outline(outline, hints, result)
    origin = outline.centroid
    cells = [_polygon(tile.geometry) for tile in tiles]
    if any(not cell.intersection(outline).area for cell in cells):
        raise _Rejected("A product tile lies outside the full capture footprint.")
    union = union_all(cells)
    if union.geom_type != "Polygon" or union.interiors or not union.is_valid:
        raise _Rejected("Product tiles contain a gap or disconnected coverage.")
    if sum(cell.area for cell in cells) > union.area * 1.001:
        raise _Rejected("Product tile coverage is duplicated or inconsistent.")
    coverage = _metric(union, origin)
    result["tile_envelope_km"] = [side / 1000 for side in _dimensions(coverage)]
    valid = _metric(outline, origin)
    if not coverage.buffer(.5).covers(valid):
        raise _Rejected("Product tiles do not cover the entire capture.")
    # A preview cropped inside a partially filled edge tile must not conceal
    # more valid data than its own footprint could contain.
    padded = valid.buffer(_EDGE_M)
    observations = []
    for cell, tile in zip(cells, tiles):
        if tile.valid_pixel:
            center = cell.intersection(outline).centroid
            observations.append((center, (timestamp(tile.datetime) - timestamp(footprint.datetime)).total_seconds(),
                                 tile.valid_pixel))
        metric = _metric(cell, origin)
        if padded.covers(metric):
            continue
        if (tile.valid_pixel is None or
                metric.intersection(padded).area < metric.area * tile.valid_pixel / 100):
            raise _Rejected("Tile valid pixels cannot be reconciled with the full capture.")
    if _needs_timing(result):
        if len(observations) < _MIN_TIMED_TILES:
            raise _Rejected("At least eight timed tiles are needed to verify the along-track length.")
        # Independently estimate the acquisition direction from tile times.
        # The fitted span may only increase the conservative size estimate.
        import numpy as np
        from shapely import get_coordinates
        from shapely.geometry import MultiPoint
        centers = get_coordinates(_metric(MultiPoint([r[0] for r in observations]), origin))
        times = np.array([r[1] for r in observations])
        weights = np.sqrt([r[2] for r in observations])
        design = np.column_stack((centers, np.ones(len(times))))
        fit, _, rank, _ = np.linalg.lstsq(design * weights[:, None], times * weights, rcond=None)
        variance = np.sum(((times - np.average(times, weights=weights**2)) * weights)**2)
        if rank != 3 or variance <= 0 or np.linalg.norm(fit[:2]) <= 1e-10:
            raise _Rejected("Tile timing cannot establish the acquisition direction.")
        residual = np.sum(((times - design @ fit) * weights)**2)
        r2 = float(1 - residual / variance)
        if not _MIN_TIMING_R2 <= r2 <= 1:
            raise _Rejected("Tile timing is too inconsistent to verify the along-track length.")
        direction = fit[:2] / np.linalg.norm(fit[:2])
        span = float(np.ptp(get_coordinates(valid) @ direction))
        result.update(timing_span_km=span / 1000, timing_r2=r2, timed_tiles=len(observations))
        result["length_km"] = max(result["length_km"], ceil(span + 2*_LENGTH_MARGIN_M) / 1000)
        if result["length_km"] > 13:
            raise _Rejected("Tile timing indicates a strip exceeding 13 km.")
    result["footprint"] = footprint.geometry
    result["valid_area_km2"] = valid.area / 1e6
    # Convert tuples to plain GeoJSON lists for revalidation after a JSON round trip.
    return json.loads(json.dumps(mapping(order), allow_nan=False))


def _evidence(rows):
    """Fingerprint only stable public measurements. Signed URLs never enter the report."""
    digest = sha256()
    for row in sorted(rows, key=lambda i: (i.collection, i.id)):
        fields = [row.collection, row.id, row.outcome_id, row.datetime, row.geometry, row.gsd,
                  row.cloud_cover, row.valid_pixel, row._lengths_m]
        digest.update(json.dumps(fields, sort_keys=True, allow_nan=False).encode())
    return digest.hexdigest()


def inspect_strip(client, outcome_id, *, contract=None):
    """Re-query both complete collections by outcome ID, independently of discovery.

    Returns JSON-compatible evidence. An ineligible result has no order geometry.
    Provider HTTP failures propagate so a permissions or service issue cannot
    be mistaken for a result with no suitable captures.
    """
    from rasterio.errors import RasterioError
    from shapely.errors import GEOSException

    outcome_id = identifier(outcome_id)
    reasons = []
    result = dict(eligible=False, reasons=reasons, outcome_id=outcome_id, capture=None,
                  geometry=None, footprint=None, length_km=None, width_km=None, area_km2=None,
                  max_gsd=None, cloud_percent=None, item_count=0, evidence_sha256=None)
    try:
        tiles = client.outcome(outcome_id, collection=_VISUAL, contract=contract, strict=True)
        previews = client.outcome(outcome_id, collection=_PREVIEW, contract=contract, strict=True)
        result["item_count"] = len(tiles)
        if not tiles or len(previews) != 1:
            raise _Rejected("Require full-resolution tiles and exactly one full capture preview.")
        scene = previews[0]
        rows = [scene, *tiles]
        if (scene.collection != _PREVIEW or any(t.collection != _VISUAL for t in tiles)
                or any(t.outcome_id != outcome_id for t in rows)
                or len({t.id for t in tiles}) != len(tiles)):
            raise _Rejected("Mismatched capture, collection or duplicate product tile.")
        result["evidence_sha256"] = _evidence(rows)
        capture = timestamp(scene.datetime)
        result["capture"] = capture.isoformat()
        if any(abs((timestamp(t.datetime) - capture).total_seconds()) > 60 for t in tiles):
            reasons.append("Product times disagree with the capture timestamp.")
        if any(t.gsd is None for t in tiles):
            reasons.append("Unknown product GSD.")
        else:
            result["max_gsd"] = max(t.gsd for t in tiles)
            if result["max_gsd"] > _MAX_GSD:
                reasons.append("A product tile exceeds 0.8 m GSD.")
        if any(t.cloud_cover is None for t in rows):
            reasons.append("Unknown cloud cover.")
        else:
            result["cloud_percent"] = max(t.cloud_cover for t in rows)
            if result["cloud_percent"] != 0:
                reasons.append("The complete capture must have 0% cloud cover.")
        if any(t.valid_pixel == 0 for t in rows):
            reasons.append("An empty product or preview cannot establish coverage.")
        if scene.gsd != 20:
            reasons.append("A 20 m archive preview is required to bound the valid footprint.")
        hints = [length for row in rows for length in row._lengths_m]
        if None in hints or len(set(hints)) > 1:
            raise _Rejected("Ambiguous strip length metadata or units.")
        geometry = _measure(scene, tiles, hints, result)
        if not reasons:
            result.update(eligible=True, geometry=geometry, tile_ids=sorted(t.id for t in tiles))
    except IncompleteSearch as exc:
        reasons.append("The complete capture could not be verified across catalogue pages. " + str(exc)[:160])
    except APIError as exc:
        if isinstance(exc, TransportError) or exc.status is not None:
            raise
        reasons.append("Catalogue data unavailable or inconsistent with the requested capture.")
    except _Rejected as exc:
        reasons.append(str(exc))
    except (GEOSException, RasterioError, TypeError, ValueError, OverflowError):
        reasons.append("The full capture geometry could not be verified.")
    return result


def _overlap(shared):
    if shared.is_empty or not shared.area:
        return 0.
    metric = _metric(shared, shared.centroid)
    # Require common imagery left after the preview-edge uncertainty is removed.
    return metric.area / 1e6 if not metric.buffer(-_EDGE_M).is_empty else 0.


def validate_trio(candidates):
    """Check three freshly inspected strips before ordering. Return shared area in km²."""
    if len(candidates) != 3 or any(not isinstance(c, dict) or c.get("eligible") is not True
                                    or c.get("reasons") for c in candidates):
        raise ValueError("Exactly three eligible full captures are required.")
    try:
        dates = {timestamp(c.get("capture")).date() for c in candidates}
        outcomes = {identifier(c.get("outcome_id")) for c in candidates}
    except APIError:
        raise ValueError("Invalid capture identifier or time.") from None
    if len(outcomes) != 3 or len(dates) != 3:
        raise ValueError("Choose three different outcomes on distinct UTC dates.")
    footprints = []
    for c in candidates:
        footprint = _polygon(c.get("footprint"))
        actual = {}
        order = _order_outline(footprint, [], actual)
        if (number(c.get("length_km"), .001, 13) is None or number(c.get("cloud_percent"), 0, 0) != 0
                or number(c.get("max_gsd"), .001, _MAX_GSD) is None
                or c["length_km"] < actual["length_km"]
                or not _polygon(c.get("geometry")).equals(order)):
            raise ValueError("Unverified size, cloud, GSD or order geometry.")
        if _needs_timing(actual) and (
                number(c.get("timing_r2"), _MIN_TIMING_R2, 1) is None
                or type(c.get("timed_tiles")) is not int or c["timed_tiles"] < _MIN_TIMED_TILES
                or number(c.get("timing_span_km"), .001, 13) is None
                or round(c["length_km"] * 1000) < round(c["timing_span_km"] * 1000 + 2 * _LENGTH_MARGIN_M, 6)):
            raise ValueError("Unverified along-track timing evidence.")
        footprints.append(footprint)
    overlap = _overlap(footprints[0].intersection(footprints[1]).intersection(footprints[2]))
    if not overlap:
        raise ValueError("No verified three-way imagery overlap.")
    return overlap


def _select(eligible, aoi):
    """Rank actual shared imagery and extra mosaic coverage, avoiding hull-only overlap."""
    pairs = {}
    for i, j in combinations(range(len(eligible)), 2):
        a, b = eligible[i], eligible[j]
        if a[0]["capture"][:10] == b[0]["capture"][:10]:
            continue
        shared = a[1].intersection(b[1])
        if shared.area and shared.intersection(aoi).area:
            pairs[i, j] = shared
    best, winner, overlap = None, [], 0.
    for i, j, k in combinations(range(len(eligible)), 3):
        if (i, j) not in pairs or (i, k) not in pairs or (j, k) not in pairs:
            continue
        shared = pairs[i, j].intersection(eligible[k][1])
        if not shared.area:
            continue
        rows, footprints = zip(eligible[i], eligible[j], eligible[k])
        # Estimate a local km²/degree² scale only for ranking. Use the actual
        # metric projection for eligibility and the reported area.
        scale = sum(r["valid_area_km2"] for r in rows) / sum(g.area for g in footprints)
        extra = sum(g.area for g in footprints) - sum(pairs[p].area for p in ((i, j), (i, k), (j, k)))
        score = (shared.area * max(0, extra) * scale**2, shared.area * scale)
        if (best is None or score > best) and shared.intersection(aoi).area:
            area = _overlap(shared)
            if area:
                best, winner, overlap = score, rows, area
    return [r["outcome_id"] for r in sorted(winner, key=lambda row: row["capture"])], overlap


def discover_strips(client, *, start, end, bbox, contract=None, max_outcomes=48, progress=None, shortlist=False):
    """Find a complementary, overlapping trio of clear Quickview captures in a WGS84 bbox."""
    from shapely.geometry import box
    from .l1c_orders import outcome_uuid

    if type(max_outcomes) is not int or not 1 <= max_outcomes <= 96:
        raise ValueError("Inspect between 1 and 96 outcomes per search.")
    if progress:
        progress("Searching Quickview-visual for clear product tiles")
    hits = client.search(start=start, end=end, bbox=bbox, collection=_VISUAL, contract=contract,
                         max_cloud=0, max_gsd=_MAX_GSD)
    ordered = sorted(hits, key=lambda row: (row.datetime, row.outcome_id), reverse=True)
    outcome_hits = {}
    for row in ordered:
        outcome_hits.setdefault(row.outcome_id, set()).add(row.id)
    outcomes = list(outcome_hits)
    screened = len(outcomes)
    if shortlist and outcomes:
        # Filter out long or cloudy captures with one catalogue request, instead
        # of resolving two collections separately for every oversized capture.
        # The shortcut is rejection-only. It never certifies an order.
        previews = client.search(start=start, end=end, bbox=bbox, collection=_PREVIEW,
                                 contract=contract, max_cloud=0)
        possible = set()
        for thumbnail in previews:
            if thumbnail.outcome_id not in outcome_hits or thumbnail.gsd != 20:
                continue
            try:
                _order_outline(_polygon(thumbnail.geometry), [], {})
            except ValueError:
                continue
            possible.add(thumbnail.outcome_id)
        outcomes = [oid for oid in outcomes if oid in possible]
    chosen = outcomes[:max_outcomes]
    candidates, eligible = [], []
    aoi = box(*bbox)
    for i, outcome in enumerate(chosen, 1):
        if progress:
            progress(f"Checking full capture {i} of {len(chosen)}")
        candidate = inspect_strip(client, outcome, contract=contract)
        candidates.append(candidate)
        if candidate["eligible"]:
            try:
                outcome_uuid(outcome)
                footprint = _polygon(candidate["footprint"])
                if not footprint.intersection(aoi).area:
                    raise ValueError("The full capture misses the search area.")
                if not outcome_hits[outcome].issubset(candidate["tile_ids"]):
                    raise ValueError("A discovery tile is missing from the full capture.")
                if not timestamp(start) <= timestamp(candidate["capture"]) <= timestamp(end, end=True):
                    raise ValueError("Full capture timestamp lies outside the requested dates.")
                eligible.append((candidate, footprint))
            except ValueError as exc:
                candidate.update(eligible=False, geometry=None)
                candidate["reasons"].append(str(exc))
    selected, overlap = _select(eligible, aoi)
    return dict(candidates=candidates, selected=selected, overlap_km2=overlap,
                total_outcomes=len(outcomes), truncated=len(chosen) < len(outcomes), screened=screened)


# Small areas with repeated acquisitions and a mix of arid land and ports.
# These are search points. Every result still goes through whole-strip checks.
DEMO_AREAS = (
    ("Big Spring", (-101.51, 32.19, -101.49, 32.21)),
    ("Midland", (-102.10, 31.98, -102.06, 32.01)),
    ("Phoenix", (-112.105, 33.435, -112.065, 33.475)),
    ("Long Beach", (-118.2240, 33.7433, -118.2114, 33.7545)),
    ("Las Vegas", (-115.19, 36.10, -115.15, 36.14)),
    ("Dubai", (55.13, 25.065, 55.16, 25.095)),
    ("Doha", (51.51, 25.27, 51.54, 25.30)),
    ("Alexandria", (29.855, 31.17, 29.89, 31.20)),
    ("Abilene", (-99.797, 32.495, -99.774, 32.508)),
    ("Reviewed pad", (-93.59, 32.01, -93.57, 32.03)),
)


def discover_demo(client, *, start, end, contract=None, progress=None):
    """Read-only screening. Stop on the first three-way overlap that passes every check."""
    scanned, best, best_count = [], None, -1
    for label, bbox in DEMO_AREAS:
        def update(message, area=label):
            if progress:
                progress(f"{area} · {message}")

        result = discover_strips(client, start=start, end=end, bbox=list(bbox), progress=update,
                                 contract=contract, max_outcomes=24, shortlist=True)
        count = sum(row["eligible"] for row in result["candidates"])
        scanned.append(dict(label=label, eligible=count, checked=len(result["candidates"]),
                            screened=result["screened"], truncated=result["truncated"]))
        if result["selected"] or count > best_count:
            best = dict(result, search_area=dict(label=label, bbox=list(bbox), start=start, end=end))
            best_count = count
        if result["selected"]:
            break
    return dict(best, scanned=scanned)
