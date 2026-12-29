"""Opt-in Copernicus GLO-30 and NGA EGM2008 terrain for local RPC warps."""
from datetime import datetime, timezone
from hashlib import sha256
from math import ceil, cos, floor, isfinite, radians
from numbers import Real
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from ..errors import ImageryError
from .io import atomic_tiff, bound_pixels, local_tiff, output_tiff

_AWS = "copernicus-dem-30m.s3.eu-central-1.amazonaws.com"
_PROJ = "cdn.proj.org"
_GRID = "us_nga_egm08_25.tif"
_LICENSE = ("https://dataspace.copernicus.eu/explore-data/data-collections/"
            "copernicus-contributing-missions/collections-description/COP-DEM")
_PRODUCT = "Copernicus WorldDEM-30"
_NOTICE = (f"produced using {_PRODUCT} © DLR e.V. 2010-2014 and © Airbus Defence and "
           "Space GmbH 2014-2018 provided under COPERNICUS by the European Union and ESA; "
           "all rights reserved.")
_DEG = 3600  # centres of one-arcsecond DSM samples per degree


def _plan(bounds, margin_m):
    try:
        west, south, east, north = bounds
    except (ValueError, TypeError) as exc:
        raise ImageryError("Expected WGS84 west, south, east and north bounds.") from exc
    if (any(not isinstance(v, Real) or isinstance(v, bool)
            for v in (west, south, east, north, margin_m))
            or not -180 <= west < east <= 180 or not -50 < south < north < 50
            or not 0 < margin_m <= 5000):
        raise ImageryError("Expected small WGS84 bounds within ±50° latitude and 0–5000 m margin.")
    # Conservative angular padding, then an extra sample on each edge for bilinear support.
    dy = margin_m / 110000
    dx = dy / cos(radians(max(abs(north), abs(south)) + dy))
    left, right = floor((west - dx) * _DEG) - 1, ceil((east + dx) * _DEG) + 2
    top, bottom = floor((-north - dy) * _DEG) - 1, ceil((-south + dy) * _DEG) + 2
    width, height = right - left, bottom - top
    if (left < -180 * _DEG or right > 180 * _DEG or top < -50 * _DEG or bottom > 50 * _DEG
            or max(width, height) > _DEG // 2 or width * height * 112**2 > 1500 * _DEG**2):
        raise ImageryError("Padded site must fit 0.5° per side, 1500 km² and ±50° latitude.")
    bound_pixels(width, height, 1_600_000)
    # Raster row index increases southward. Each COG includes its north and west edge.
    tiles = [(x, y) for x in range(left // _DEG, (right - 1) // _DEG + 1)
             for y in range(top // _DEG, (bottom - 1) // _DEG + 1)]
    if len(tiles) > 4:
        raise ImageryError("At most four GLO-30 tiles are supported.")
    return left, top, width, height, tiles


def _location(tile):
    if tile is None:
        return _PROJ, "/" + _GRID, 96 << 20
    lon, row = tile
    lat = -row - 1
    north = f"{'N' if lat >= 0 else 'S'}{abs(lat):02d}_00"
    east = f"{'E' if lon >= 0 else 'W'}{abs(lon):03d}_00"
    key = f"Copernicus_DSM_COG_10_{north}_{east}_DEM"
    return _AWS, f"/{key}/{key}.tif", 64 << 20


def _download(tile, path):
    """Direct TLS only. No application session, netrc, proxy, redirects or retries."""
    import certifi
    import urllib3

    host, key, limit = _location(tile)
    digest = sha256()
    started = monotonic()
    try:
        with urllib3.HTTPSConnectionPool(host, port=443, cert_reqs="CERT_REQUIRED",
                                         ca_certs=certifi.where()) as pool:
            with pool.urlopen("GET", key, headers={"Accept-Encoding": "identity"},
                              redirect=False, retries=False, preload_content=False,
                              decode_content=False, timeout=urllib3.Timeout(connect=10, read=45)) as response:
                if response.status != 200 or response.headers.get("Content-Encoding", "identity") != "identity":
                    raise ImageryError(f"Terrain source {host} did not return a complete unencoded file.")
                size = response.headers.get("Content-Length")
                if size is not None and (not size.isdecimal() or len(size) > 10 or not 8 <= int(size) <= limit):
                    raise ImageryError("Unexpected terrain response length.")
                received = 0
                with path.open("xb") as file:
                    for chunk in response.stream(256 * 1024, decode_content=False):
                        received += len(chunk)
                        if received > limit or monotonic() - started > 300:
                            raise ImageryError("Terrain transfer exceeded its size or duration limit.")
                        digest.update(chunk)
                        file.write(chunk)
                if received < 8 or (size is not None and received != int(size)):
                    raise ImageryError("Incomplete terrain download.")
    except urllib3.exceptions.HTTPError as exc:
        raise ImageryError(f"Public terrain download failed at {host}.") from exc
    local_tiff(path)
    return f"https://{host}{key}", digest.hexdigest()


def _validate(ds, geoid=False):
    if (ds.dtypes != ("float32",) or ds.scales != (1.0,) or ds.offsets != (0.0,)
            or not ds.crs or ds.crs.to_epsg() not in ((4326, 4979) if geoid else (4326,))
            or ds.units[0] not in (None, "metre", "meter", "m")
            or not all(map(isfinite, ds.transform))
            or ds.block_shapes[0][0] * ds.block_shapes[0][1] > 4096**2):
        raise ImageryError("Unexpected public terrain GeoTIFF metadata.")
    bound_pixels(ds.width, ds.height, 38_000_000)


def _surface(ds, tile, destination, left, top):
    """Copy aligned point samples without resampling the native DSM."""
    import numpy as np
    from rasterio.transform import from_origin
    from rasterio.windows import Window

    _validate(ds)
    x, y = tile
    expected = from_origin(x - .5 / _DEG, -y + .5 / _DEG, 1 / _DEG, 1 / _DEG)
    if ds.shape != (_DEG, _DEG) or not ds.transform.almost_equals(expected, precision=1e-9):
        raise ImageryError("Unexpected GLO-30 tile registration.")
    tx, ty = x * _DEG, y * _DEG
    x0, y0 = max(left, tx), max(top, ty)
    x1 = min(left + destination.shape[1], tx + _DEG)
    y1 = min(top + destination.shape[0], ty + _DEG)
    values = ds.read(1, window=Window(x0 - tx, y0 - ty, x1 - x0, y1 - y0), masked=True)
    destination[y0 - top:y1 - top, x0 - left:x1 - left] = values.filled(np.nan)


def _add_geoid(ds, surface, left, top):
    """NGA values are N, the signed geoid undulation, so h = H + N."""
    import numpy as np
    from rasterio.windows import Window

    _validate(ds, geoid=True)
    tr = ds.transform
    lon0, lat0 = tr.c + tr.a / 2, tr.f + tr.e / 2
    tags = ds.tags()
    if (ds.shape != (4321, 8640) or tr.b or tr.d or abs(tr.a - 1 / 24) > 1e-10
            or abs(tr.e + 1 / 24) > 1e-10 or abs(lat0 - 90) > 1e-7
            or min(abs(lon0 + 180), abs(lon0)) > 1e-7
            or tags.get("target_crs_epsg_code", "3855") != "3855"
            or tags.get("TYPE", "VERTICAL_OFFSET_GEOGRAPHIC_TO_VERTICAL") != "VERTICAL_OFFSET_GEOGRAPHIC_TO_VERTICAL"):
        raise ImageryError("Unexpected EGM2008 geoid grid.")
    height, width = surface.shape
    x = ((left + np.arange(width)) / _DEG - lon0) * 24
    y = (lat0 + (top + np.arange(height)) / _DEG) * 24
    ix, iy = np.floor(x).astype(int), np.floor(y).astype(int)
    # Read a few global rows to support longitude wrapping on either grid convention.
    rows = ds.read(1, window=Window(0, iy[0], ds.width, iy[-1] - iy[0] + 2),
                   masked=True).filled(np.nan)
    fx = x - ix
    samples = rows[:, ix % ds.width] * (1 - fx) + rows[:, (ix + 1) % ds.width] * fx
    if not np.isfinite(samples).all() or (np.abs(samples) > 150).any():
        raise ImageryError("Missing or invalid EGM2008 undulation.")
    for n in np.unique(iy - iy[0]):
        selected = np.flatnonzero(iy == n + iy[0])
        fy = (y[selected] - iy[selected])[:, None]
        surface[selected] += samples[n] * (1 - fy) + samples[n + 1] * fy


def prepare_terrain(bounds, destination, *, margin_m=1000, download=False):
    """Build a local WGS84 ellipsoidal DSM covering (west, south, east, north).

    Set download=True explicitly to retrieve public GLO-30 and NGA EGM2008
    GeoTIFFs. No site coordinates are sent beyond the enclosing tile names.
    Original temporary downloads are deleted on success and on errors.
    """
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    if download is not True:
        raise ImageryError("Public terrain retrieval requires explicit download=True.")
    left, top, width, height, tiles = _plan(bounds, margin_m)
    surface = np.full((height, width), np.nan, dtype="float32")
    try:
        target = output_tiff(destination)
        metadata = {}
        with (TemporaryDirectory(dir=target.parent) as scratch,
              rasterio.Env(GDAL_PAM_ENABLED="NO", GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
                           GTIFF_POINT_GEO_IGNORE="FALSE", GDAL_CACHEMAX=32 << 20)):
            for i, tile in enumerate([*tiles, None]):
                key = "GEOID" if tile is None else f"DSM_{i + 1}"
                path = Path(scratch) / f"{key}.tif"
                metadata[key + "_URL"], metadata[key + "_SHA256"] = _download(tile, path)
                with rasterio.open(local_tiff(path), driver="GTiff") as ds:
                    if tile is None:
                        _add_geoid(ds, surface, left, top)
                    else:
                        _surface(ds, tile, surface, left, top)
                path.unlink()
            if not np.isfinite(surface).all() or surface.min() < -1000 or surface.max() > 10000:
                raise ImageryError("Terrain coverage is incomplete or elevations are implausible.")
            transform = from_origin((left - .5) / _DEG, (.5 - top) / _DEG, 1 / _DEG, 1 / _DEG)
            profile = dict(driver="GTiff", width=width, height=height, count=1, dtype="float32",
                           crs="EPSG:4326", transform=transform, tiled=True,
                           blockxsize=256, blockysize=256, compress="deflate", predictor=3)
            with atomic_tiff(target, profile) as ds:
                ds.write(surface, 1)
                ds.set_band_unit(1, "m")
                ds.set_band_description(1, "WGS84 ellipsoidal surface height")
                ds.update_tags(AREA_OR_POINT="Point", VERTICAL_DATUM="WGS84 ELLIPSOIDAL",
                               PROCESSOR="GLO30_DSM_PLUS_EGM2008", GEOID_SOURCE="NGA EGM2008 via PROJ, public domain",
                               ATTRIBUTION=_NOTICE, LICENSE_URL=_LICENSE, MARGIN_M=str(margin_m),
                               ACCESSED_UTC=datetime.now(timezone.utc).isoformat(), **metadata)
    except (OSError, rasterio.errors.RasterioError, ValueError) as exc:
        raise ImageryError("Could not read or save public terrain GeoTIFFs.") from exc
    return Path(destination)
