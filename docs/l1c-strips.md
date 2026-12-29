# Selecting full strips for an L1C mosaic

The strip inspector reads STAC metadata. It makes no orders and downloads no assets. Install the `geo` or `lab` extra and configure the normal Spotlite API credentials and contract.

## Try a search over Long Beach

```python
from spotlite import SatellogicClient
from spotlite.api.strips import discover_strips, inspect_strip, validate_trio

with SatellogicClient() as client:
    report = discover_strips(
        client,
        bbox=(-118.2240, 33.7433, -118.2114, 33.7545),
        start="2026-01-01",
        end="2026-12-01",
        progress=print,
    )
    for row in report["candidates"]:
        print(row["outcome_id"], row["length_km"], row["reasons"])
    if report["selected"]:
        reviewed = [inspect_strip(client, oid) for oid in report["selected"]]
        print("Shared area in km²", validate_trio(reviewed))
```

These are example search coordinates and dates. Availability depends on the contract and catalogue. The newest 48 matching outcomes are checked by default. Set `max_outcomes` from 1 to 96 or narrow the dates if `truncated` is true. An empty `selected` list means that no qualifying trio was verified among the inspected outcomes. A bad or incomplete search raises an error.

## Why two archive collections are checked

1. Search [Quickview-visual product tiles](https://developers.satellogic.com/data/processing-levels/l1basic.html) for the requested area and interval. These 2 km grid cells can include nodata beyond the edge of the image.
2. Re-query **every** product tile for the outcome with no spatial, time or quality filter. Re-query [the single archive preview](https://developers.satellogic.com/data/processing-levels/quickview-thumbnail.html) by the same outcome ID and contract. Its `geometry` describes the complete valid capture. The preview pixel spacing is 20 m. The 0.8 m limit applies to the product tiles.
3. Reject an uncertain final page, mismatched advertised counts, duplicate item IDs, inconsistent outcomes, missing discovery tiles, gaps, invalid topology or incomplete coverage. The tile union must cover the preview within 0.5 m of coordinate precision. Every tile must overlap the scene. Edge tiles extending beyond the preview tolerance require a valid-pixel fraction consistent with the footprint.
4. Require 0% reported cloud cover for the preview and every tile. Missing cloud cover, the provider's 999 sentinel and missing product GSD fail the check. [Provider cloud detection](https://developers.satellogic.com/data/image-processing/image-processing.html) is an estimate. A clear report does not rule out haze or detection errors.
5. Keep three different outcome UUIDs on distinct UTC dates. Tile capture times can vary by seconds. The preview timestamp identifies the capture date. The selection favors both common imagery and additional coverage. It requires three-way overlap inside the search area and enough common coverage to survive a 40 m inward buffer. The reported `overlap_km2` measures the full shared footprint before buffering.

## Interpreting the size check

The order polygon is the convex hull of the full valid capture in WGS84. The inspector enforces [archive geometry requirements](https://developers.satellogic.com/aleph-v2/web-ui/archive-geometry-requirements.html), including a solid polygon of at least 4 km² with no more than 500 ring coordinates.

Spotlite densifies the boundary and projects it into a local WGS84 azimuthal equidistant CRS centred on the scene. For an elongated, near-rectangular four-corner footprint, the length is the largest of the long axis of its oriented envelope, the longest actual edge and the timing-based span when required. Irregular or ambiguous shapes use the maximum projected separation or an enclosing diagonal. Spotlite adds 100 m at each end for five 20 m preview pixels and rounds **up** to a metre. Any larger explicitly reported strip or capture length in metres or kilometres also applies. Ambiguous units or conflicting length metadata disqualify the outcome.

If the footprint diagonal plus 200 m exceeds 13 km, the long edges alone cannot establish eligibility. Spotlite requires at least eight timed tiles and fits acquisition time to the tile centres weighted by the valid-pixel percentage. The fit must have full rank, a measurable time gradient and weighted R² of at least 0.98. The capture span in that direction can only increase the length estimate. Missing, constant or inconsistent timing disqualifies the capture. The report includes `timed_tiles`, `timing_r2` and `timing_span_km` for this check.

The additional distance is a rejection margin only. It leaves the order polygon unchanged. The smaller two-pixel tolerance for reconciling tile coverage remains separate. The catalogue polygon is the provider's representation of the strip. A simplified edge can differ from a rasterized mask and the length check is an estimate.

- `length_km` is this conservative bound. It must be at most 13 km. This can exclude captures close to the threshold. The cross-strip diagonal is reported separately as `diagonal_km`.
- `long_axis_km` and `width_km` describe the oriented envelope of the order polygon. `area_km2` measures that polygon. `valid_area_km2` measures the actual footprint.
- `tile_envelope_km` includes grid padding and is recorded separately. The search box has no role in measuring strip length.
- `evidence_sha256` fingerprints the product and preview IDs, timestamps, footprints and quality measurements. It excludes asset URLs, request headers and secrets. The order workflow repeats the full inspection before submitting and rejects changed evidence.

This bound depends on Satellogic publishing the complete valid footprint. The inspector rejects unverifiable coverage and cannot independently verify unpublished sensor data.
