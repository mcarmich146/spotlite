"""Windowed RGB processing for the local lab. All regions are in source pixels."""

import math
import os
import shutil
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import rasterio
from rasterio.enums import Resampling
from rasterio.fill import fillnodata
from rasterio.transform import Affine
from rasterio.vrt import WarpedVRT
from rasterio.warp import transform
from rasterio.windows import Window

_PROVENANCE = ("OUTCOME_ID", "COLLECTION", "CAPTURE_UTC", "TILE_COUNT", "ITEM_ID", "SOURCE_GRIDS")


from ...errors import AnalyticsError


class RasterError(AnalyticsError):
    """A validation failure safe to display in the lab."""


def _provenance(src):
    tags = src.tags()
    return {k: tags[k] for k in _PROVENANCE if k in tags}


def describe(path):
    with rasterio.open(path) as src:
        pixel_size = None
        if src.crs and src.crs.is_projected:
            # Area-equivalent spacing handles rotation and non-metre projected units.
            pixel_size = math.sqrt(abs(src.transform.determinant)) * src.crs.linear_units_factor[1]
        elif src.crs and src.crs.is_geographic:
            from pyproj import Geod
            # Geographic pixel spacing varies with latitude. Measure at the centre.
            cx, cy = (src.width - 1) / 2, (src.height - 1) / 2
            corners = [src.transform * (cx+x, cy+y) for x, y in ((0, 0), (1, 0), (1, 1), (0, 1))]
            lon, lat = transform(src.crs, "EPSG:4326", *zip(*corners))
            area, _ = Geod(ellps="WGS84").polygon_area_perimeter(lon, lat)
            if math.isfinite(area):
                pixel_size = math.sqrt(abs(area))
        return dict(width=src.width, height=src.height,
                    crs=src.crs.to_string() if src.crs else None, pixel_size=pixel_size)


def prepare(source: Path, progress):
    """Build internal overviews once, down to a single small preview."""
    # Overviews inherit the TIFF codec, but not its compression level or predictor.
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True, GDAL_NUM_THREADS="2",
                      ZSTD_LEVEL_OVERVIEW="1", ZLEVEL_OVERVIEW="1", PREDICTOR_OVERVIEW="2"), \
            rasterio.open(source, "r+") as src:
        levels = []
        factor = 1
        while max(src.shape) > 256 * factor:
            factor *= 2
            levels.append(factor)
        # GDAL reports rounded factors for odd dimensions.
        if len(src.overviews(1)) < len(levels):
            progress("Building image overviews")
            src.build_overviews(levels, Resampling.average)
            src.update_tags(ns="rio_overview", resampling="average")
            progress("Image overviews ready")
    return source


def _region(src, region):
    if region is None:
        return Window(0, 0, src.width, src.height)
    if len(region) != 4 or not all(type(i) is int for i in region):
        raise RasterError("Select a rectangular area in whole source pixels.")
    x, y, width, height = region
    if min(x, y) < 0 or min(width, height) < 1 or x + width > src.width or y + height > src.height:
        raise RasterError("Select an area inside the source image.")
    return Window(x, y, width, height)


@contextmanager
def _output(destination, src, crop, width, height, tags, progress):
    """Commit a single GeoTIFF only after all tiles, masks and overviews succeed."""
    from .storage import tiff_options

    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise RasterError("Output already exists.")
    if destination.resolve() == Path(src.name).resolve():
        raise RasterError("The output must have a different filename from the source.")
    # Three bytes per pixel plus the pyramid, internal mask and block overhead.
    if width * height * 4.25 > shutil.disk_usage(destination.parent).free:
        raise RasterError("Insufficient disk space. Select a smaller area or scale.")
    affine = src.window_transform(crop) @ Affine.scale(crop.width / width, crop.height / height)
    with NamedTemporaryFile(dir=destination.parent, suffix=".tif", delete=False) as tmp:
        path = Path(tmp.name)
    try:
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(
            path, "w", driver="GTiff", width=width, height=height, count=3,
            dtype="uint8", crs=src.crs, transform=affine, photometric="RGB",
            tiled=True, blockxsize=256, blockysize=256, BIGTIFF="IF_SAFER",
            sparse_ok=True, **tiff_options(src.crs),
        ) as out:
            out.update_tags(SOURCE_WINDOW=",".join(map(str, crop.flatten())), **tags)
            yield out
        prepare(path, progress)
        os.link(path, destination)
    finally:
        path.unlink(missing_ok=True)


def _patch(src, tile, model, scale):
    # Align the context to the same transformer windows even for arbitrary crops.
    # Clip real boundaries to let the model apply its own edge padding.
    x, y, w, h = tile.flatten()
    margin = getattr(model, "margin", 32)
    left, top = max(0, x - x % 8 - margin), max(0, y - y % 8 - margin)
    right, bottom = min(src.width, x + w + margin), min(src.height, y + h + margin)
    padded = Window(left, top, right - left, bottom - top)
    mask = src.dataset_mask(window=padded)
    dx, dy = x - left, y - top
    valid = mask[dy:dy+h, dx:dx+w]
    if not valid.any():
        return None
    solid = valid.all()
    if not solid:
        valid = valid.repeat(scale, 0).repeat(scale, 1)

    rgb = src.read((1, 2, 3), window=padded)
    if not mask.all():
        # Limit dark fringes from no-data borders. Discard all inferred no-data
        # pixels after processing, even if the model returns nonzero values.
        rgb[:, mask == 0] = 0
        for band in rgb:
            fillnodata(band, mask=mask, max_search_distance=8)
    result = model.enhance(np.ascontiguousarray(rgb.transpose(1, 2, 0)))
    if result.shape != (padded.height * scale, padded.width * scale, 3) or result.dtype != np.uint8:
        raise RasterError("Processor returned unexpected image dimensions or data type.")
    result = result[dy*scale:(dy+h)*scale, dx*scale:(dx+w)*scale]
    if solid:
        return result.transpose(2, 0, 1), np.full(result.shape[:2], 255, dtype="uint8")
    return np.where(valid[None] > 0, result.transpose(2, 0, 1), 0), valid


def _write_patch(src, out, crop, tile, model, scale, progress, on_write=None):
    """Retry a failed block at a smaller size on the same GPU, without redoing previous blocks."""
    retry = False
    if tile.width <= getattr(model, "step", math.inf) and tile.height <= getattr(model, "step", math.inf):
        try:
            patch = _patch(src, tile, model, scale)
        except (RuntimeError, NotImplementedError):
            if getattr(model, "device", None) != "mps" or not hasattr(model, "reduce_step"):
                raise
            retry = True
        if not retry:
            if patch is None:
                return 0
            rgb, valid = patch
            target = Window((tile.col_off - crop.col_off) * scale, (tile.row_off - crop.row_off) * scale,
                            tile.width * scale, tile.height * scale)
            out.write(rgb, window=target)
            out.write_mask(valid, window=target)
            if on_write:
                on_write(tile, rgb, valid)
            return 1
        # Outside the exception scope GPU tensors from the failed frame can be released.
        if not model.reduce_step():
            raise RasterError("Apple GPU failed at the smallest block size. Use Original or restart with SPOTLITE_DEVICE=cpu.")
        progress(f"Retrying on the Apple GPU with {model.step} px blocks")
    step = model.step
    return sum(_write_patch(src, out, crop,
                            Window(tile.col_off+x, tile.row_off+y, min(step, tile.width-x), min(step, tile.height-y)),
                            model, scale, progress, on_write)
               for y in range(0, tile.height, step) for x in range(0, tile.width, step))


def _windows(crop, step, prioritize):
    """Visit the middle block early, then stream the rest in row order."""
    def tile(x, y):
        return Window(crop.col_off + x, crop.row_off + y,
                      min(step, crop.width - x), min(step, crop.height - y))

    center = None
    if prioritize:
        center = (round((crop.width-step)/(2*step))*step, round((crop.height-step)/(2*step))*step)
        yield tile(*center)
    for y in range(0, crop.height, step):
        for x in range(0, crop.width, step):
            if (x, y) != center:
                yield tile(x, y)


def enhance(source: Path, destination: Path, model, scale: int, region, progress, report=None, preview=None):
    """Run inference on overlapping tiles, writing just each tile's central pixels."""
    from time import monotonic

    if type(scale) is not int or scale not in (2, 4):
        raise RasterError("Choose 2× or 4× enhancement.")
    step = getattr(model, "step", 512 if "lanczos" in model.name.lower() else 128)
    with rasterio.open(source) as src:
        if src.driver != "GTiff" or src.count < 3 or any(t != "uint8" for t in src.dtypes[:3]):
            raise RasterError("Super-resolution requires a local 8-bit RGB GeoTIFF.")
        crop = _region(src, region)
        if crop.width * crop.height * scale**2 > 400_000_000:
            raise RasterError("Output exceeds 400 megapixels; select a smaller region.")
        width, height = crop.width * scale, crop.height * scale
        tags = {**_provenance(src), "PROCESSOR": model.name, "SCALE": str(scale)}
        total = math.ceil(crop.width / step) * math.ceil(crop.height / step)
        with _output(destination, src, crop, width, height, tags, progress) as out:
            count = processed = 0
            start = monotonic()
            precisions = set()
            pending = preview if total >= 9 else None

            def wrote(tile, rgb, valid):
                nonlocal pending
                if hasattr(model, "precision"):
                    precisions.add(model.precision)
                if pending and np.count_nonzero(valid) >= valid.size / 4:
                    # Use the very same enhanced pixels as the final GeoTIFF.
                    before = src.read((1, 2, 3), window=tile)
                    pending(list(tile.flatten()), before, rgb, valid)
                    pending = None

            for tile in _windows(crop, step, bool(pending)):
                progress(f"Enhancing tile {count + 1}/{total}")
                processed += _write_patch(src, out, crop, tile, model, scale, progress, wrote)
                count += 1
                if report:
                    eta = None if count < 3 else round((monotonic()-start) * (total-count) / count)
                    report(completed=count, total=total, eta_seconds=eta,
                           device=model.device, precision=getattr(model,"precision",None))
            if not processed:
                raise RasterError("The selected area has no valid source imagery.")
            out.update_tags(DEVICE=model.device)
            if hasattr(model, "precision"):
                out.update_tags(PRECISION="+".join(sorted(precisions)), PROCESSING_MODE=model.mode,
                                BLOCK_PIXELS=model.step, CONTEXT_PIXELS=model.margin)
            progress(f"Processed {processed} tiles")
    return destination
