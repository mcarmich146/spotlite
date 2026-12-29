"""Reusable grid-aware raster transformations."""
from pathlib import Path
from .io import atomic_tiff, local_tiff, bound_pixels
from ..errors import ImageryError


def chip(source, destination, *, bounds, bounds_crs="EPSG:4326"):
    """Extract an intersecting chip in the source grid; bounds are left,bottom,right,top."""
    import rasterio
    from rasterio.warp import transform_bounds
    from rasterio.windows import from_bounds, Window
    from math import floor, ceil
    with rasterio.open(local_tiff(source)) as src:
        if not src.crs or src.transform.b or src.transform.d:
            raise ImageryError("Chipping requires a north-up georeferenced source.")
        b = transform_bounds(bounds_crs, src.crs, *bounds)
        win = from_bounds(*b, transform=src.transform)
        x, y = floor(win.col_off), floor(win.row_off)
        win = Window(x, y, ceil(win.col_off+win.width)-x, ceil(win.row_off+win.height)-y)
        try:
            win = win.intersection(Window(0, 0, src.width, src.height))
        except rasterio.errors.WindowError:
            raise ImageryError("Requested chip does not intersect raster.") from None
        bound_pixels(win.width, win.height)
        profile = src.profile.copy()
        profile.update(driver="GTiff", width=int(win.width), height=int(win.height), transform=src.window_transform(win),
                       tiled=True, blockxsize=256, blockysize=256, compress="deflate")
        with atomic_tiff(destination, profile) as out:
            out.write(src.read(window=win))
            out.write_mask(src.dataset_mask(window=win))
            out.scales = src.scales
            out.offsets = src.offsets
            out.update_tags(PROCESSOR="chip")
    return Path(destination)


def normalized_difference(source, destination, *, positive_band, negative_band, name="normalized_difference"):
    """Two explicitly selected 1-based bands, e.g. NIR/red for NDVI from calibrated values."""
    import numpy as np
    import rasterio
    with rasterio.open(local_tiff(source)) as src:
        if any(type(b) is not int or not 1 <= b <= src.count for b in (positive_band, negative_band)) or positive_band == negative_band:
            raise ValueError("Choose two distinct 1-based band indexes.")
        profile = dict(driver="GTiff", width=src.width, height=src.height, count=1,
                       dtype="float32", crs=src.crs, transform=src.transform, nodata=float("nan"),
                       tiled=True, blockxsize=256, blockysize=256, compress="deflate")
        with atomic_tiff(destination, profile) as out:
            for _, win in out.block_windows(1):
                a, b = src.read((positive_band, negative_band), window=win, masked=True).astype("float32")
                a = a * src.scales[positive_band-1] + src.offsets[positive_band-1]
                b = b * src.scales[negative_band-1] + src.offsets[negative_band-1]
                valid = ~(np.ma.getmaskarray(a) | np.ma.getmaskarray(b)) & np.isfinite(a.data) & np.isfinite(b.data)
                den = a.data + b.data
                valid &= np.abs(den) > 1e-8
                result = np.full(a.shape, np.nan, dtype="float32")
                np.divide(a.data-b.data, den, out=result, where=valid)
                out.write(result, 1, window=win)
                out.write_mask(valid.astype("uint8")*255, window=win)
            out.update_tags(PROCESSOR=name, POSITIVE_BAND=positive_band, NEGATIVE_BAND=negative_band)
    return Path(destination)


def mosaic(sources, destination, *, method="first", support_path=None):
    """Merge north-up pixel-aligned rasters; preserve gaps and valid zeros.

    First valid source wins (default). Optional feathering is restricted to
    uint8 visual products; it injects display-only interpolation into overlaps.
    A separate support raster counts valid source observations. No implicit
    reprojection, radiometric matching or image-plane registration.
    """
    from contextlib import ExitStack
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from .grid import grid_profile
    paths=list(sources)
    if not 1<=len(paths)<=64 or method not in ("first","feather"):
        raise ValueError("Choose 1–64 sources and first/feather merging.")
    if support_path is not None and Path(support_path).resolve()==Path(destination).resolve():
        raise ValueError("Use distinct mosaic and support outputs.")
    with ExitStack() as stack:
        rasters=[stack.enter_context(rasterio.open(local_tiff(p))) for p in paths]
        first=rasters[0]
        if not first.crs or any((r.crs,r.dtypes,r.count,r.scales,r.offsets)!=(first.crs,first.dtypes,first.count,first.scales,first.offsets)
              or not np.allclose(r.res,first.res,atol=1e-9,rtol=1e-9) or r.transform.b or r.transform.d
              or r.transform.a<=0 or r.transform.e>=0 for r in rasters):
            raise ImageryError("Mosaic requires matching north-up CRS, band types, scales and sampling.")
        if method=="feather" and (first.count>4 or any(t!="uint8" for t in first.dtypes)):
            raise ImageryError("Feathering is for display-only uint8 imagery with at most four bands.")
        w,s,e,n=min(r.bounds.left for r in rasters),min(r.bounds.bottom for r in rasters),max(r.bounds.right for r in rasters),max(r.bounds.top for r in rasters)
        xres,yres=first.res
        width,height=round((e-w)/xres),round((n-s)/yres)
        bound_pixels(width,height,8_000_000 if method=="feather" else 25_000_000)
        if width*height*first.count*np.dtype(first.dtypes[0]).itemsize>256*1024**2:
            raise ImageryError("Mosaic exceeds memory budget.")
        data=np.zeros((first.count,height,width),dtype="float32" if method=="feather" else first.dtypes[0])
        support=np.zeros((height,width),dtype="uint8")
        weight=np.zeros((height,width),dtype="float32") if method=="feather" else None
        for r in rasters:
            x,y=(r.bounds.left-w)/xres,(n-r.bounds.top)/yres
            if abs(x-round(x))>1e-5 or abs(y-round(y))>1e-5:
                raise ImageryError("Mosaic tile grids are not pixel-aligned; coregister or reproject first.")
            x,y=round(x),round(y)
            if x<0 or y<0 or x+r.width>width or y+r.height>height:
                raise ImageryError("Mosaic alignment is inconsistent.")
            values=r.read()
            mask=(r.dataset_mask()>0)&np.isfinite(values).all(axis=0)
            sl=(slice(y,y+r.height),slice(x,x+r.width))
            observed=support[sl]
            view=data[:,sl[0],sl[1]]
            if method=="first":
                fresh=mask&(observed==0)
                view[:,fresh]=values[:,fresh]
            else:
                from scipy.ndimage import distance_transform_edt
                # Padded edges guarantee distance to the nearest footprint
                # boundary even when an input is entirely valid.
                weights=np.minimum(distance_transform_edt(np.pad(mask,1))[1:-1,1:-1],64).astype("float32")
                weights[~mask]=0
                view+=values.astype("float32")*weights[None]
                weight[sl]+=weights
            observed+=mask.astype("uint8")
        valid=support>0
        if not valid.any():raise ImageryError("No usable mosaic pixels.")
        if method=="feather":
            np.divide(data,weight[None],out=data,where=valid[None])
            data=np.rint(data).clip(0,255).astype("uint8")
        profile=first.profile.copy()
        profile.update(driver="GTiff",width=width,height=height,transform=from_origin(w,n,xres,yres),
                       tiled=True,blockxsize=256,blockysize=256,compress="deflate")
        with atomic_tiff(destination,profile) as out:
            out.write(data);out.write_mask(valid.astype("uint8")*255)
            out.scales=first.scales;out.offsets=first.offsets
            out.update_tags(PROCESSOR="mosaic",METHOD=method,SOURCES=len(paths),
                            QUANTITATIVE="false" if method=="feather" else "source_samples")
        if support_path is not None:
            try:
                with rasterio.open(destination) as ref, atomic_tiff(support_path,grid_profile(ref,1,dtype="uint8")) as out:
                    out.write(support,1);out.write_mask(np.full((height,width),255,dtype="uint8"))
                    out.update_tags(PROCESSOR="observation_count",OBSERVATIONS=len(paths))
            except Exception:
                Path(destination).unlink(missing_ok=True)
                raise
    return Path(destination)


def to_cog(source, destination):
    """Create a tiled, compressed Cloud Optimized GeoTIFF from a local TIFF."""
    import os
    import tempfile
    import rasterio
    from rasterio.shutil import copy
    from .io import output_tiff
    source, destination = local_tiff(source), output_tiff(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        temp = Path(tmp)/"image.tif"
        copy(source, temp, driver="COG", compress="DEFLATE", blocksize=512,
             overview_resampling="AVERAGE", BIGTIFF="IF_SAFER")
        os.chmod(temp, 0o600)
        with rasterio.open(temp) as r:
            if r.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") != "COG":
                raise ImageryError("GDAL did not report COG layout.")
        os.link(temp,destination)
    return destination


def difference(reference, moving, destination, *, band=1):
    """Signed moving-minus-reference on an identical grid, respecting masks and scales."""
    import numpy as np
    import rasterio
    with rasterio.open(local_tiff(reference)) as a, rasterio.open(local_tiff(moving)) as b:
        if (not a.crs or (a.crs,a.transform,a.shape) != (b.crs,b.transform,b.shape)
                or type(band) is not int or not 1 <= band <= min(a.count,b.count)):
            raise ImageryError("Change detection requires an identical georeferenced grid and valid band.")
        profile=dict(driver="GTiff",width=a.width,height=a.height,count=1,dtype="float32",
                     crs=a.crs,transform=a.transform,nodata=float("nan"),tiled=True,
                     blockxsize=256,blockysize=256,compress="deflate")
        with atomic_tiff(destination,profile) as out:
            for _,win in out.block_windows(1):
                ra=a.read(band,window=win,masked=True).astype("float32")*a.scales[band-1]+a.offsets[band-1]
                rb=b.read(band,window=win,masked=True).astype("float32")*b.scales[band-1]+b.offsets[band-1]
                delta=(rb-ra).filled(np.nan)
                valid=np.isfinite(delta)
                out.write(delta,1,window=win)
                out.write_mask(valid.astype("uint8")*255,window=win)
            out.update_tags(PROCESSOR="signed_difference",BAND=band)
    return Path(destination)


def pixel_chip(source, destination, *, window):
    """Extract a pixel-aligned x,y,width,height window without resampling."""
    import rasterio
    from rasterio.windows import Window
    from .grid import grid_profile
    if len(window)!=4 or any(type(v) is not int for v in window) or min(window[:2])<0 or min(window[2:])<1:
        raise ValueError("Expected nonnegative pixel origin and positive dimensions.")
    x,y,w,h=window
    bound_pixels(w,h)
    with rasterio.open(local_tiff(source)) as src:
        if x+w>src.width or y+h>src.height:
            raise ImageryError("Selected pixel window exceeds raster bounds.")
        import numpy as np
        if w*h*sum(np.dtype(d).itemsize for d in src.dtypes)>256*1024**2:
            raise ImageryError("Pixel chip exceeds decoded sample budget.")
        win=Window(x,y,w,h)
        profile=grid_profile(src,src.count,dtype=src.dtypes[0],nodata=src.nodata)
        profile.update(width=w,height=h,transform=src.window_transform(win))
        with atomic_tiff(destination,profile) as out:
            out.write(src.read(window=win))
            out.write_mask(src.dataset_mask(window=win))
            out.scales=src.scales;out.offsets=src.offsets
            out.update_tags(PROCESSOR="pixel_chip",SOURCE_WINDOW=str(window))
    return Path(destination)
