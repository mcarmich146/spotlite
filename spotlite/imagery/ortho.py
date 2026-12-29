"""Local L1C frame orthorectification on a shared, north-up metric grid.

Coordinates use WGS84 ellipsoidal heights. No network elevation service,
automatic sea-level fallback or affine approximation of the sensor model.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from math import ceil, floor, isfinite
from numbers import Real
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from ..errors import ImageryError
from .io import atomic_tiff, bound_pixels, local_tiff

if TYPE_CHECKING:
    from rasterio import Affine, CRS

_FRAME_PIXELS = 100_000_000  # Includes 9344 x 7000 Mark V anchor frames.
_GRID_PIXELS = 1_000_000_000
_SCALAR = {f"{axis}_{suffix}" for axis in ("LINE", "SAMP", "LAT", "LONG", "HEIGHT")
           for suffix in ("OFF", "SCALE")}
_VECTORS = {f"{axis}_{kind}_COEFF" for axis in ("LINE", "SAMP") for kind in ("NUM", "DEN")}
_ENV = dict(GDAL_CACHEMAX=64 * 1024**2, GDAL_PAM_ENABLED="NO",
            GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR", GTIFF_REPORT_COMPD_CS="YES")


@contextmanager
def _processing():
    """Limit GDAL caching and sidecar discovery, redact driver error details."""
    import rasterio
    from rasterio._err import CPLE_BaseError

    try:
        with rasterio.Env(**_ENV):
            yield
    except (CPLE_BaseError, rasterio.errors.RasterioError, OSError, ValueError, TypeError, OverflowError,
            RuntimeError, KeyError) as exc:
        raise ImageryError("Cannot read or transform this L1C frame, RPCs or terrain model.") from exc


@dataclass(frozen=True)
class OrthoGrid:
    """North-up, square pixels. A smaller explicit grid can clip the output."""

    crs: CRS
    transform: Affine
    width: int
    height: int

    def __post_init__(self):
        from rasterio.crs import CRS

        crs = CRS.from_user_input(self.crs)
        t = self.transform
        if (not crs.is_projected or crs.linear_units_factor[1] != 1
                or not all(map(isfinite, t)) or t.a <= 0 or t.a != -t.e or t.b or t.d):
            raise ImageryError("Use a north-up, square-pixel projected grid in metres.")
        if type(self.width) is not int or type(self.height) is not int or min(self.width, self.height) <= 0:
            raise ImageryError("Grid dimensions must be positive integers.")
        bound_pixels(self.width, self.height, _GRID_PIXELS)
        object.__setattr__(self, "crs", crs)

    @property
    def bounds(self):
        from rasterio.transform import array_bounds

        return array_bounds(self.height, self.width, self.transform)


def _sidecar(path):
    """Parse GDAL RPC00B key/value text, including numbered coefficients."""
    path = Path(path)
    if path.suffix.lower() != ".txt" or path.is_symlink() or not path.is_file():
        raise ImageryError("Expected a local RPC text file.")
    with path.open("rb") as stream:
        raw = stream.read(65537)
    if len(raw) > 65536:
        raise ImageryError("RPC file exceeds 64 KiB.")
    fields = {}
    for line in raw.decode("utf-8-sig").splitlines():
        match = re.match(r"^\s*([A-Za-z_0-9]+)\s*[:=]\s*(.*?)\s*$", line)
        if match:
            key, value = match.groups()
            key = key.upper()
            if key in fields:
                raise ImageryError("Duplicate RPC text field.")
            fields[key] = value.strip(" ();").replace(",", " ")
    for name in _VECTORS:
        if name not in fields:
            numbered = [fields.get(f"{name}_{i}") for i in range(1, 21)]
            if any(not v for v in numbered):
                raise ImageryError("Missing RPC coefficients.")
            fields[name] = " ".join(numbered)
    return fields


def _parse_rpc(fields):
    from rasterio.rpc import RPC

    if not (_SCALAR | _VECTORS) <= fields.keys() or any(not fields[k].strip() for k in _SCALAR):
        raise ImageryError("Missing required RPC metadata.")
    for name in _VECTORS:
        if len(fields[name].split()) != 20:
            raise ImageryError("Expected 20 coefficients per RPC polynomial.")
    # RPC.from_gdal allows trailing units on scalar offsets and scales.
    rpc = RPC.from_gdal({k: fields[k] for k in _SCALAR | _VECTORS})
    for name, values in rpc.to_gdal().items():
        nums = [float(v) for v in values.split()]
        if (not all(map(isfinite, nums)) or (name.endswith("_SCALE") and nums[0] <= 0)
                or (name.endswith("_DEN_COEFF") and nums[0] == 0)):
            raise ImageryError("Invalid RPC scales, offsets or coefficients.")
    if not (-90 < rpc.lat_off < 90 and -180 <= rpc.long_off <= 180):
        raise ImageryError("RPC origin is outside WGS84 coordinates.")
    return rpc


def _bound_blocks(ds):
    """GDAL must decompress a whole source block even for a one-pixel read."""
    import numpy as np

    for (rows, cols), dtype in zip(ds.block_shapes, ds.dtypes):
        if rows * cols * ds.count * np.dtype(dtype).itemsize > 64 * 1024**2:
            raise ImageryError("Source TIFF blocks are too large. Use a tiled GeoTIFF.")


def _frame_rpc(src, rpc_path):
    import numpy as np

    bound_pixels(src.width, src.height, _FRAME_PIXELS)
    if max(src.shape) > 32768:
        raise ImageryError("Expected individual L1C anchor frames.")
    if src.dtypes != ("uint16",) * 4 or src.nodata not in (None, 0):
        raise ImageryError("L1C requires four uint16 analytic bands with zero nodata.")
    _bound_blocks(src)
    if rpc_path is None:
        sibling = Path(src.name).with_name(Path(src.name).stem + "_rpc.txt")
        if sibling.exists():
            rpc_path = sibling
    tags = src.tags(ns="RPC")
    embedded = _parse_rpc(tags) if tags else None
    if rpc_path is None:
        if embedded is None:
            raise ImageryError("L1C requires embedded RPCs or an analytic_rpc.txt file.")
        return embedded
    sidecar = _parse_rpc(_sidecar(rpc_path))
    if embedded is not None:
        a, b = embedded.to_gdal(), sidecar.to_gdal()
        for k in _SCALAR | _VECTORS:
            if not np.allclose(np.fromstring(a[k], sep=" "), np.fromstring(b[k], sep=" "),
                               rtol=1e-7, atol=1e-9):
                raise ImageryError("Embedded RPCs disagree with the sidecar.")
        return embedded
    return sidecar


def read_rpc(source, rpc_path=None):
    """Check the frame and sensor geometry, returning a rasterio.rpc.RPC."""
    import rasterio

    with _processing(), rasterio.open(local_tiff(source), driver="GTiff") as src:
        rpc = _frame_rpc(src, rpc_path)
        _footprint(src, rpc, dict(RPC_HEIGHT=rpc.height_off))
        return rpc


def _terrain(dem, height_m):
    import rasterio

    if (dem is None) == (height_m is None):
        raise ImageryError("Choose one WGS84 ellipsoidal DEM or explicit height_m.")
    if dem is None:
        if (not isinstance(height_m, Real) or isinstance(height_m, bool)
                or not isfinite(height_m) or not -1000 <= height_m <= 10000):
            raise ImageryError("Specify an ellipsoidal ground height in metres.")
        return dict(RPC_HEIGHT=float(height_m))
    path = local_tiff(dem)
    with rasterio.open(path, driver="GTiff") as ds:
        if (ds.count != 1 or not ds.crs or ds.transform.a <= 0 or ds.transform.e >= 0
                or ds.transform.b or ds.transform.d or ds.scales != (1.0,) or ds.offsets != (0.0,)
                or ds.dtypes[0].startswith("complex") or ds.units[0] not in (None, "metre", "meter", "m")):
            raise ImageryError("Expected an unscaled north-up single-band DEM in metres.")
        _bound_blocks(ds)
        # A missing vertical CRS is the caller's declaration of ellipsoidal metres.
        # Never silently apply a geoid shift using unavailable PROJ grid files.
        wkt = ds.crs.to_wkt().upper()
        datum_tags = {k.upper(): v.upper() for k, v in {**ds.tags(), **ds.tags(1)}.items()}
        vertical = ("VERTICAL_DATUM", "VERT_DATUM", "VERTICAL_CRS", "ELEVATION_DATUM")
        allowed = {"ELLIPSOID", "ELLIPSOIDAL", "WGS84", "WGS 84", "WGS84 ELLIPSOIDAL", "EPSG:4979"}
        if ("VERT_CS[" in wkt or "VERTCRS[" in wkt or "COMPD_CS[" in wkt
                or any(k in datum_tags and datum_tags[k] not in allowed for k in vertical)):
            raise ImageryError("Convert the DEM to WGS84 ellipsoidal metres before use.")
    return dict(RPC_DEM=str(path), RPC_DEMINTERPOLATION="bilinear", RPC_DEM_APPLY_VDATUM_SHIFT="NO")


def _check_dem(path, lon, lat):
    """Require complete valid support, including bilinear interpolation neighbours."""
    import numpy as np
    import rasterio
    from rasterio.transform import rowcol
    from rasterio.warp import transform
    from rasterio.windows import Window

    with rasterio.open(path, driver="GTiff") as ds:
        x, y = transform("EPSG:4326", ds.crs, lon, lat)
        row, col = rowcol(ds.transform, x, y, op=lambda v: v)
        x0, y0 = floor(min(col) - .5), floor(min(row) - .5)
        x1, y1 = ceil(max(col) + .5), ceil(max(row) + .5)
        if x0 < 0 or y0 < 0 or x1 > ds.width or y1 > ds.height:
            raise ImageryError("DEM must cover the complete frame with a margin.")
        bound_pixels(x1 - x0, y1 - y0, _GRID_PIXELS)
        for i in range(y0, y1, 1024):
            for j in range(x0, x1, 1024):
                window = Window(j, i, min(1024, x1 - j), min(1024, y1 - i))
                heights = ds.read(1, window=window, masked=True)
                if (np.any(heights.mask) or not np.isfinite(heights.data).all()
                        or heights.min() < -1000 or heights.max() > 10000):
                    raise ImageryError("DEM contains missing or implausible terrain heights.")


def _footprint(src, rpc, terrain):
    """Densify image boundaries and check inverse convergence throughout."""
    import numpy as np
    from rasterio.transform import RPCTransformer

    cols, rows = np.meshgrid(np.linspace(0, src.width, 17), np.linspace(0, src.height, 17))
    # Relief can move the extrema between corners. Sample the entire sensor
    # perimeter at most 32 source pixels apart in addition to interior points.
    x = np.linspace(0, src.width, ceil(src.width / 32) + 1)
    y = np.linspace(0, src.height, ceil(src.height / 32) + 1)
    cols = np.concatenate((cols.ravel(), x, x, np.zeros_like(y), np.full_like(y, src.width)))
    rows = np.concatenate((rows.ravel(), np.zeros_like(x), np.full_like(x, src.height), y, y))
    with RPCTransformer(rpc, RPC_PIXEL_ERROR_THRESHOLD=.01, RPC_MAX_ITERATIONS=40,
                        **terrain) as transformer:
        lon, lat = transformer.xy(rows, cols, offset="ul")
        lon, lat = np.asarray(lon), np.asarray(lat)
        if (not (np.abs(lon) <= 180).all() or not (np.abs(lat) < 90).all()
                or np.ptp(lon) == 0 or np.ptp(lat) == 0 or np.ptp(lon) > 180):
            raise ImageryError("RPC geolocation failed. Check frame metadata and DEM coverage.")
        r, c = transformer.rowcol(lon, lat, op=lambda v: v)
        if not (np.hypot(r - rows, c - cols) < .1).all():
            raise ImageryError("RPC inverse transformation did not converge.")
    if "RPC_DEM" in terrain:
        _check_dem(terrain["RPC_DEM"], lon, lat)
    return lon, lat


def _extent(footprints, crs, resolution, clip=None):
    from rasterio.transform import from_origin
    from rasterio.warp import transform

    xs, ys = [], []
    for lon, lat in footprints:
        x, y = transform("EPSG:4326", crs, lon, lat)
        xs.extend(x)
        ys.extend(y)
    if not all(map(isfinite, xs + ys)):
        raise ImageryError("Footprint is outside the projection.")
    # Snap outwards, retaining one pixel around the sampled perimeter.
    left, top = (clip.transform.c, clip.transform.f) if clip else (0, 0)
    i0 = floor((min(xs) - left) / resolution) - 1
    i1 = ceil((max(xs) - left) / resolution) + 1
    j0 = floor((top - max(ys)) / resolution) - 1
    j1 = ceil((top - min(ys)) / resolution) + 1
    if clip:
        i0, j0 = max(0, i0), max(0, j0)
        i1, j1 = min(clip.width, i1), min(clip.height, j1)
        if i0 >= i1 or j0 >= j1:
            raise ImageryError("Frame does not intersect the requested grid.")
    origin = from_origin(left + i0 * resolution, top - j0 * resolution, resolution, resolution)
    return OrthoGrid(crs, origin, i1 - i0, j1 - j0)


def plan_grid(sources, *, rpc_paths=None, dem=None, height_m=None, resolution=.8, dst_crs=None):
    """Plan an aligned union grid for a flat list of local L1C frame paths.

    Supply ellipsoidal elevations via dem or height_m. rpc_paths, if present,
    pairs each input with its text file (None to use automatic discovery).
    The default projection is the UTM zone at the centre of the union.
    """
    import rasterio
    from rasterio.crs import CRS

    with _processing():
        frames = list(sources)
        paths = [None] * len(frames) if rpc_paths is None else list(rpc_paths)
        if not frames or len(frames) != len(paths):
            raise ImageryError("Provide frames with one optional RPC file per frame.")
        if (not isinstance(resolution, Real) or isinstance(resolution, bool)
                or not isfinite(resolution) or resolution <= 0):
            raise ImageryError("Resolution must be a positive distance in metres.")
        terrain = _terrain(dem, height_m)
        footprints = []
        for source, path in zip(frames, paths):
            with rasterio.open(local_tiff(source), driver="GTiff") as src:
                footprints.append(_footprint(src, _frame_rpc(src, path), terrain))
        if dst_crs is None:
            west = min(x.min() for x, _ in footprints)
            east = max(x.max() for x, _ in footprints)
            south = min(y.min() for _, y in footprints)
            north = max(y.max() for _, y in footprints)
            if south < -80 or north > 84 or east - west > 180:
                raise ImageryError("Use a local projection within the UTM latitude range.")
            zone = min(60, 1 + floor(((west + east) / 2 + 180) / 6))
            dst_crs = (32600 if south + north >= 0 else 32700) + zone
        return _extent(footprints, CRS.from_user_input(dst_crs), resolution)


def _order(src, band_order):
    from rasterio.enums import ColorInterp

    if band_order is None:
        # Current L1C v1.5+ uses BGRN. Trust explicit RGB metadata for older data.
        rgb = (ColorInterp.red, ColorInterp.green, ColorInterp.blue)
        band_order = "RGBN" if src.colorinterp[:3] == rgb else "BGRN"
    if band_order not in ("RGBN", "BGRN"):
        raise ImageryError("Use RGBN or BGRN as the L1C source band order.")
    return (1, 2, 3, 4) if band_order == "RGBN" else (3, 2, 1, 4)


@contextmanager
def _warp_source(src, rpc, cloud_mask, directory):
    """Apply quality masks before interpolation, and attach sidecar-only RPCs.

    GDAL's band-to-array warper reads RPCs from the dataset itself. Passing
    rpcs= alone cannot override missing dataset metadata on this code path.
    """
    import numpy as np
    import rasterio
    from rasterio.enums import MaskFlags

    explicit_mask = any(MaskFlags.per_dataset in flags or MaskFlags.alpha in flags
                        for flags in src.mask_flag_enums)
    if cloud_mask is None and not explicit_mask and src.tags(ns="RPC"):
        yield src
        return
    with TemporaryDirectory(dir=directory) as scratch:
        tmp = Path(scratch) / "masked.tif"
        quality = rasterio.open(local_tiff(cloud_mask), driver="GTiff") if cloud_mask is not None else None
        try:
            if quality and (quality.shape != src.shape or quality.count != 1
                            or quality.dtypes[0] not in ("uint8", "uint16")):
                raise ImageryError("Expected a single cloud mask on the original frame's pixel grid.")
            if quality:
                _bound_blocks(quality)
            with rasterio.open(tmp, "w", driver="GTiff", width=src.width, height=src.height,
                               count=4, dtype="uint16", nodata=0, rpcs=rpc, tiled=True,
                               blockxsize=512, blockysize=512, sparse_ok=True) as out:
                for _, window in out.block_windows(1):
                    values = src.read(window=window)
                    if explicit_mask:
                        values[:, src.dataset_mask(window=window) == 0] = 0
                    if quality:
                        # Satellogic clear = 1. Exclude haze, cloud and unknown classes.
                        clear = quality.read(1, window=window, masked=True).filled(0) == 1
                        values[:, ~clear] = 0
                    if np.any(values):
                        out.write(values, window=window)
        finally:
            if quality:
                quality.close()
        with rasterio.open(tmp, driver="GTiff") as prepared:
            yield prepared


def orthorectify(source, destination, *, grid, rpc_path=None, dem=None, height_m=None,
                 cloud_mask=None, band_order=None, crop=True):
    """Warp a single L1C anchor frame into a tiled uint16 RGBN GeoTIFF.

    Pass the same WGS84 ellipsoidal DEM or explicit height used for plan_grid.
    By default each frame covers its snapped subregion of the common grid.
    With crop=False the output covers the entire grid, suitable for comparisons.
    A cloud mask, when supplied, must be on the original sensor pixel grid.
    """
    import numpy as np
    import rasterio
    from rasterio.enums import ColorInterp, Resampling
    from rasterio.warp import reproject

    if not isinstance(grid, OrthoGrid):
        raise ImageryError("Use a projected OrthoGrid from plan_grid.")
    with _processing(), rasterio.open(local_tiff(source), driver="GTiff") as src:
        rpc = _frame_rpc(src, rpc_path)
        terrain = _terrain(dem, height_m)
        footprint = _footprint(src, rpc, terrain)
        clipped = _extent([footprint], grid.crs, grid.transform.a, clip=grid)
        output = clipped if crop else grid
        bands = _order(src, band_order)
        profile = dict(driver="GTiff", width=output.width, height=output.height, count=4,
                       dtype="uint16", crs=output.crs, transform=output.transform, nodata=0,
                       tiled=True, blockxsize=512, blockysize=512, compress="deflate",
                       predictor=2, BIGTIFF="IF_SAFER")
        with atomic_tiff(destination, profile) as dst, \
                _warp_source(src, rpc, cloud_mask, Path(destination).parent) as prepared:
            dst.colorinterp = (ColorInterp.red, ColorInterp.green, ColorInterp.blue, ColorInterp.undefined)
            dst.descriptions = ("Red", "Green", "Blue", "Near Infrared")
            dst.scales = tuple(src.scales[b - 1] for b in bands)
            dst.offsets = tuple(src.offsets[b - 1] for b in bands)
            dst.update_tags(PROCESSOR="L1C_RPC", HEIGHT_MODEL="ellipsoidal_dem" if dem is not None
                            else "ellipsoidal_constant", CLOUD_MASK="clear_only" if cloud_mask else "none",
                            SOURCE_BAND_ORDER="RGBN" if bands[0] == 1 else "BGRN")
            if height_m is not None:
                dst.update_tags(HEIGHT_M=str(float(height_m)))
            source_bands = rasterio.band(prepared, bands)
            valid_count = 0
            for _, window in dst.block_windows(1):
                values = np.zeros((4, int(window.height), int(window.width)), dtype=np.uint16)
                reproject(source_bands, values, rpcs=rpc, src_crs="EPSG:4326", src_nodata=0,
                          dst_crs=output.crs, dst_transform=dst.window_transform(window),
                          dst_nodata=0, resampling=Resampling.bilinear, warp_mem_limit=64,
                          SRC_METHOD="RPC", RPC_PIXEL_ERROR_THRESHOLD=.01, RPC_MAX_ITERATIONS=40,
                          UNIFIED_SRC_NODATA="YES", **terrain)
                valid = np.any(values != 0, axis=0)
                valid_count += np.count_nonzero(valid)
                dst.write(values, window=window)
                dst.write_mask(valid.astype("uint8") * 255, window=window)
            if valid_count == 0:
                raise ImageryError("No usable pixels after RPC warp and quality masking.")
            dst.update_tags(VALID_PIXELS=str(valid_count))
    return Path(destination)
