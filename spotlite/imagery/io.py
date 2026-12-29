"""Local raster inputs only; atomic outputs with explicit pixel budgets."""
from contextlib import contextmanager
from pathlib import Path
import os
from tempfile import NamedTemporaryFile
from ..errors import ImageryError

MAX_PIXELS = 25_000_000


def local_tiff(path):
    p = Path(path)
    if p.suffix.lower() not in {".tif", ".tiff"} or not p.is_file() or p.is_symlink():
        raise ImageryError("Expected an existing local TIFF file.")
    with p.open("rb") as handle:
        if handle.read(4) not in (b"II*\0", b"MM\0*", b"II+\0", b"MM\0+"):
            raise ImageryError("Expected TIFF file signature.")
    return p.resolve()


def output_tiff(path):
    p = Path(path)
    if p.suffix.lower() not in {".tif", ".tiff"} or p.is_symlink() or p.exists():
        raise ImageryError("Expected a new local TIFF filename.")
    p.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    return p.resolve()


def bound_pixels(width, height, limit=MAX_PIXELS):
    if not 0 < width * height <= limit:
        raise ImageryError("Raster exceeds pixel budget; use a smaller chip or window.")


@contextmanager
def atomic_tiff(path, profile):
    import rasterio
    path = output_tiff(path)
    with NamedTemporaryFile(dir=path.parent, suffix=".tif", delete=False) as handle:
        temp = Path(handle.name)
    try:
        with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(temp, "w", **profile) as out:
            yield out
        os.link(temp, path)
    finally:
        temp.unlink(missing_ok=True)
