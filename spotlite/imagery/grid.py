"""Bounded reprojection onto an explicit local reference grid."""
from pathlib import Path
from .io import local_tiff, atomic_tiff, bound_pixels
from ..errors import ImageryError


def read_grid(src, reference, bands=None, *, nearest=False, max_pixels=4_000_000):
    """Return float32 values and a validity mask on reference's grid.

    All bands retain stored sample values, not scale/offset calibration.
    Missing cells are NaN; reference validity is not silently applied.
    """
    import numpy as np
    from rasterio.enums import Resampling
    from rasterio.warp import reproject
    if src.crs is None or reference.crs is None:
        raise ImageryError("Both rasters must have georeferencing.")
    bands=tuple(range(1,src.count+1)) if bands is None else tuple(bands)
    if not 1<=len(bands)<=16 or any(type(n) is not int or not 1<=n<=src.count for n in bands):
        raise ImageryError("Invalid band selection.")
    bound_pixels(reference.width,reference.height,max_pixels)
    bound_pixels(src.width,src.height,25_000_000)
    grid=dict(src_transform=src.transform,src_crs=src.crs,
              dst_transform=reference.transform,dst_crs=reference.crs)
    source_valid=src.dataset_mask()>0
    mask=np.zeros(reference.shape,dtype="uint8")
    reproject(source_valid.astype("uint8"),mask,**grid,resampling=Resampling.nearest)
    out=np.full((len(bands),*reference.shape),np.nan,dtype="float32")
    for pos,band in enumerate(bands):
        data=src.read(band,masked=True).astype("float32").filled(np.nan)
        data[~source_valid]=np.nan
        reproject(data,out[pos],**grid,src_nodata=np.nan,dst_nodata=np.nan,
                  resampling=Resampling.nearest if nearest else Resampling.bilinear)
    valid=(mask>0)&np.isfinite(out).all(axis=0)
    out[:,~valid]=np.nan
    return out,valid


def grid_profile(reference, count, *, dtype="float32", nodata=None):
    return dict(driver="GTiff",width=reference.width,height=reference.height,count=count,
                dtype=dtype,nodata=nodata,crs=reference.crs,transform=reference.transform,
                tiled=True,blockxsize=256,blockysize=256,compress="deflate")


def regrid(source, reference, destination, *, nearest=False):
    import rasterio
    with rasterio.open(local_tiff(source)) as src, rasterio.open(local_tiff(reference)) as ref:
        pixels,valid=read_grid(src,ref,nearest=nearest)
        with atomic_tiff(destination,grid_profile(ref,src.count,nodata=float("nan"))) as out:
            out.write(pixels)
            out.write_mask(valid.astype("uint8")*255)
            out.scales=src.scales
            out.offsets=src.offsets
            out.update_tags(PROCESSOR="geospatial_regrid",INTERPOLATION="nearest" if nearest else "bilinear")
    return Path(destination)
