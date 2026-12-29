# Prepare elevations for L1C orthorectification

`prepare_terrain` builds a local terrain GeoTIFF from the Copernicus GLO-30
digital surface model and the NGA EGM2008 geoid. Install the `geo` extra.
Downloads happen only when the caller explicitly sets `download=True`.

Use the bounding rectangle of **all complete anchor frames** from the three
strips. The Big Spring, Texas rectangle below illustrates the coordinate order.
Replace it with the actual frame union before processing.

```python
from spotlite.imagery.terrain import prepare_terrain
from spotlite.imagery.ortho import plan_grid, orthorectify

bounds = (-101.51, 32.20, -101.40, 32.32)  # west, south, east, north
dem = prepare_terrain(bounds, "big-spring-ellipsoid.tif", download=True)
# frames holds the local analytic GeoTIFF paths for every strip.
grid = plan_grid(frames, dem=dem, resolution=0.8)
orthorectify(frames[0], "first-ortho.tif", grid=grid, dem=dem)
```

Reuse the saved DEM for all frames. Keep it outside version control.
See [the ortho guide](l1c-ortho.md) for mask handling and grouping by strip.

## Elevation convention

The [Copernicus product specification and conditions](https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM)
identify GLO-30 heights as EGM2008 (EPSG:3855). GLO-30 represents the surface,
including vegetation and structures. Its one-arcsecond sampling is coarse
relative to L1C sensor pixels. Check alignment near steep slopes or tall structures.

The [NGA grid distributed by PROJ](https://cdn.proj.org/us_nga_egm08_25.tif)
provides signed geoid undulation at 2.5 arcminutes. Spotlite interpolates it
bilinearly at the native surface sample centres. The conversion uses
**h = H + N**, where h is WGS84 ellipsoidal height, H is the original
EGM2008 height and N is the signed undulation. See the
[PROJ grid convention](https://proj.org/en/stable/specifications/geodetictiffgrids.html)
and [NOAA height relation](https://www.ngs.noaa.gov/GEOID/GPSonBM96/gpsbms.html).
The output stores float32 metres, an EPSG:4326 horizontal grid and the
`VERTICAL_DATUM=WGS84 ELLIPSOIDAL` tag. Avoid applying a second geoid shift.

## Transfer and coverage limits

- The default `margin_m=1000` pads each edge and can be changed up to 5000 m.
  The padded site must fit between 50°S and 50°N where
  [the AWS tiles](https://copernicus-dem-30m.s3.amazonaws.com/readme.html)
  have uniform longitude spacing. Choose a site clear of the antimeridian.
- Each padded side can span at most 0.5°. A conservative 1500 km² area limit
  and a 1.6 million output pixel limit also apply.
- Each call downloads up to four one-degree tiles (64 MiB each) and one
  global geoid grid (96 MiB cap), up to 352 MiB in total. The public hosts
  are `copernicus-dem-30m.s3.eu-central-1.amazonaws.com` and `cdn.proj.org`.
  A tile request reveals the enclosing degree cell. No Satellogic API calls
  or credentials are involved. HTTPS redirects are refused.
- Downloads are temporary. Each source URL, received SHA-256 digest and the
  processing timestamp are embedded in the output for provenance. The hashes
  document the received bytes and are not independent publisher signatures.
  Missing tiles, gaps and invalid grids fail the operation. The destination
  must be new. The completed GeoTIFF is published atomically.

## Attribution and redistribution

The [GLO-30 open dataset](https://registry.opendata.aws/copernicus-dem/)
is supplied under the Copernicus terms linked above. The generated file is
a modified product. Include the **complete adapted-product notice** in the
output's `ATTRIBUTION` tag when communicating or redistributing it. To print
the exact credit for use in a legend or accompanying document, run

```python
import rasterio

with rasterio.open("big-spring-ellipsoid.tif") as src:
    print(src.tags()["ATTRIBUTION"])
```

Retain the licence link. For research, the dataset DOI is
[10.5270/ESA-c5d3d65](https://doi.org/10.5270/ESA-c5d3d65).
The [PROJ NGA distribution notes](https://github.com/OSGeo/PROJ-data/blob/master/us_nga/us_nga_README.txt)
identify the EGM2008 geoid grid as public domain. Credit NGA and PROJ for
that grid. These data terms apply separately from the Spotlite code licence.
