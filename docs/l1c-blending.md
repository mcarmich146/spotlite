# Blend orthorectified strips

Install the `geo` extra and [prepare the L1C frames](l1c-ortho.md) on a
common north-up projected grid. Keep all frames from the same capture
together, in the order you want them filled. Within each group the first
valid RGB sample wins. A group contributes one observation at each pixel,
even where several frames overlap.

## Preview and export

This example uses three captures. Each directory contains only the
orthorectified output frames for that capture. Use new output names for
each run. The input frames remain untouched.

```python
from pathlib import Path
from spotlite.imagery.advanced_mosaic import advanced_mosaic

groups = [sorted(Path("ortho").glob(f"strip-{i}-frame-*.tif")) for i in range(3)]
preview = advanced_mosaic(
    groups, "overview.tif", max_side=1200,
    strip_previews=["first.tif", "second.tif", "third.tif"],
)

report = advanced_mosaic(
    groups, "rgb.tif", support_path="support.tif",
    method="seam", feather_px=32, balance=True,
    percentiles=(2, 98), gamma=1.0,
)
print(report["valid_pixels_by_strip"], report["selected_pixels_by_strip"])
print(report["warnings"])
```

The overview and the individual strip previews have the same bounds,
projection and pixel grid. Each strip preview shows its full usable
footprint before cutlines, using the common display adjustments.
Previews use nearest samples on a smaller grid. Fine features and narrow
gaps may be missing. Inspect the exported GeoTIFF at native sampling.

## Select the seams

| Method | Use it when | How pixels are selected |
| --- | --- | --- |
| `seam` | You want to keep features intact across dates | Choose a seam through areas with small RGB differences, favoring strip interiors. |
| `first` | One date or viewing angle has priority | Use the first valid strip, then fill gaps in order. |
| `median` | Transient objects obscure a stable background | Take the median in each channel, averaging the middle two samples for an even count. Feathering is disabled. |

Automatic seams are approximate. The engine builds a common sample grid
up to 1,200 pixels on the longer side, capped at 4.32 million samples
across all strips. It then compares each incoming strip with the mosaic
so far using a binary minimum cut on a grid up to **320 pixels on the
longer side**. This favors routes that avoid high color differences.
Input order can change the result. Identical footprints favor the earlier
strip. At export, the renderer interpolates signed distances to these
regions and checks actual source validity and cutlines at every output
pixel. It reads color values from the original orthorectified frames.

For a 13 km extent, one seam grid cell is about 41 m across. A small
building or vehicle can fall between samples. Draw a cutline around
critical features and inspect their edges at full resolution.

In Lab, draw a closed polygon on the strip you want to trim. The SDK
accepts a parallel list of WGS84 GeoJSON Polygon or MultiPolygon
geometries in longitude, latitude order. Use `None` for an uncut strip.
Pixels inside a polygon are eligible. Holes and areas outside it are
excluded. To give one strip exclusive control over a feature, exclude
that feature from the competing strips or put the preferred strip first
and choose `method="first"`. Leave some overlap for blending.

```python
import json

# Draw a polygon in a GIS and export it as a WGS84 GeoJSON geometry or Feature.
keep_middle = json.loads(Path("middle.geojson").read_text())
edited = advanced_mosaic(
    groups, "edited-rgb.tif", support_path="edited-support.tif",
    cutlines=[None, keep_middle, None], method="seam", feather_px=12,
)
```

## Choose feather width and color adjustments

- **Feather radius** uses the native output grid. At 0.8 m sampling,
  32 pixels reach 25.6 m into each side of an interior seam. Start there
  for open terrain. Try 4–12 pixels near roads or buildings if doubled
  edges appear, or 0 for a hard boundary. Increase toward 64–128 pixels
  for smooth terrain with gradual tone changes. The limit is 256. Only
  eligible pixels contribute. Correct registration errors upstream.
- **Color balance** matches each channel using common valid samples
  after cutlines. Supply cloud masks during orthorectification to remove
  cloud and haze. The engine compares up to 65,536 matched samples per
  pair, rejects large residuals, and estimates robust gain and offset.
  Flat or weakly correlated channels receive an offset alone in the pair
  fit. A weighted least-squares solution combines overlapping pairs,
  using the earliest strip in each connected group as its color reference.
  Fewer than 32 common samples leave a pair unmatched. Check `balance`
  in the report for gains, offsets, reference strips and inlier counts.
  Use `balance=False` to preserve differences between dates.
- **Stretch and gamma** control the final display. The default 2nd and
  98th percentiles are shared across strips for each channel. Try
  `percentiles=(0.5, 99.5)` to retain more shadow and highlight detail.
  A gamma above 1 brightens midtones. For already rendered 8-bit imagery,
  start with `percentiles=None, gamma=1.0` to use the existing 0–255
  range. To preserve the original RGB values where selected, also choose
  `balance=False, method="first", feather_px=0` on unscaled inputs.

## Verify the result

The compressed output contains red, green and blue uint8 bands and an
internal validity mask. Black can be valid. The optional single-band
support TIFF counts eligible strips after masks and cutlines. Zero means
no coverage. Both coverage and overlap fractions use the whole output
rectangle as their denominator. `support_histogram[k]` counts pixels
covered by exactly `k` strips.

`valid_pixels_by_strip` counts eligible pixels for each capture.
`selected_pixels_by_strip` counts the winning strip before feathering,
and is null for the median. A strip can provide overlap without winning
any pixels. Check the warnings and adjust cutlines or priority if all
three dates should be visible.

The renderer uses 512-pixel tiles with a halo equal to the feather
radius. It supports up to 8 strips, 128 frames in total and a union
grid of at most 1.6 billion pixels with neither side over 100,000 pixels.
The preview option accepts up to 2,048 pixels on its longest side.
The resulting RGB mosaic is a display product. Use the original calibrated
frames for quantitative comparisons, vegetation indices or change analysis.
