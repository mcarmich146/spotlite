# Orthorectify L1C anchor frames

Install the `geo` extra. Each [Satellogic L1C](https://developers.satellogic.com/data/processing-levels/ortho-ready.html)
capture contains one or more four-band analytic frames. Keep the frames grouped
by capture when compositing so overlaps within one strip count as a single
observation.

## Choose a ground model

Use a local, north-up, single-band GeoTIFF DEM with **WGS84 ellipsoidal
heights in metres**. Include the entire frame bounding rectangle plus a margin
for interpolation. Missing cells, unconverted compound vertical coordinate
systems and known non-ellipsoidal datum tags are rejected. Supplying a DEM
without a vertical datum declares its values to be ellipsoidal metres. Verify
this against its source metadata. An EPSG:4326 horizontal CRS alone says
nothing about height.

Convert orthometric elevations to ellipsoidal heights before processing.
Use the correct local geoid model. With the usual geoid undulation convention,
ellipsoidal height equals orthometric height plus geoid undulation.
Spotlite does not download geoid grids or infer a correction.

For a nearly flat area without a DEM, replace the terrain dictionary below
with `{"height_m": surveyed_height_m}`. Use a measured ellipsoidal ground
height. Relief then remains uncorrected. For example, at 25° off nadir a
20 m elevation error can displace features by roughly 9 m.

## Process local frames

The sample assumes one directory per capture. Pass the same terrain
dictionary to grid planning and every warp. Every destination must be new.

```python
from pathlib import Path
from spotlite.imagery.ortho import plan_grid, orthorectify
from spotlite.imagery.advanced_mosaic import advanced_mosaic

captures = [Path("strip-a"), Path("strip-b"), Path("strip-c")]
strips = [sorted(folder.glob("*_analytic.tif")) for folder in captures]
if not all(strips):
    raise ValueError("Provide one or more analytic frames per strip.")
terrain = {"dem": Path("terrain-ellipsoidal.tif")}
grid = plan_grid([p for strip in strips for p in strip], resolution=0.8, **terrain)

groups = []
for i, strip in enumerate(strips):
    group = []
    for j, source in enumerate(strip):
        stem = source.stem.removesuffix("_analytic")
        mask = source.with_name(f"{stem}_cloud.tif")
        output = Path("ortho") / f"strip-{i}-frame-{j}.tif"
        group.append(orthorectify(
            source, output, grid=grid, **terrain,
            cloud_mask=mask if mask.is_file() else None,
        ))
    groups.append(group)

report = advanced_mosaic(groups, "mosaic.tif", support_path="observations.tif")
```

Use explicit paths from the delivery manifest if your file names differ.
`read_rpc(source, rpc_path=None)` checks a local frame independently.
The loader looks for embedded RPCs and a sibling `*_analytic_rpc.txt`.
It checks agreement if both exist. For other names, supply a flat
`rpc_paths` list to `plan_grid` and each corresponding `rpc_path` to
`orthorectify`. A missing or non-invertible sensor model stops processing.

## Interpret the result

- By default, grid planning uses the local UTM zone. Specify `dst_crs` to
  choose a different projected CRS with metre units. Each frame is cropped
  to its aligned subregion. Use `crop=False` for a full common extent.
- GDAL applies RPC geometry with the supplied terrain and bilinear
  resampling. A sensor round-trip check detects failed inversions. Absolute
  accuracy still needs independent ground checks.
- A supplied [Satellogic cloud mask](https://developers.satellogic.com/data/image-processing/image-processing.html)
  must match its source frame. Only clear pixels (class 1) contribute to
  resampling. Omitting a mask leaves cloud and haze in the image.
- The frame output keeps 16-bit samples, scale and offset metadata, and an
  internal validity mask. The order is red, green, blue, near infrared.
  Explicit RGB labels are honored. Unlabelled input defaults to the
  blue-first order used by L1C v1.5 and later. Set `band_order="RGBN"`
  for legacy red-first data or `"BGRN"` to override ambiguous labels.
- Keep these four-band frames for analysis. The final three-band uint8
  mosaic is for display. Grid spacing specifies output sampling and
  does not establish native image resolution.
- Warps use 512-pixel tiles. Masked or sidecar-only input may require a
  temporary TIFF of about 523 MB for a 9344 × 7000 frame, in addition to
  intermediate frames and final products.
