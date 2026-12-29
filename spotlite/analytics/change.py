"""Polygonize spatially supported signed pixel differences."""
from dataclasses import dataclass
from pathlib import Path
import json
import os
import tempfile
from ..imagery.io import local_tiff, atomic_tiff, bound_pixels
from ..imagery.grid import grid_profile
from ..errors import AnalyticsError


@dataclass(frozen=True)
class ChangeResult:
    mask: Path
    geojson: Path
    regions: int
    changed_pixels: int
    comparable_pixels: int
    fraction_changed: float


def regions(difference, destination, geojson_path, *, threshold=30., min_pixels=16, max_regions=1000):
    """Threshold positive/negative change, remove tiny components, polygonize.

    Input must be a pre-aligned signed difference raster. Threshold is in its
    stored units; the mask is -1/0/+1 and never asserts a change cause.
    """
    import numpy as np
    import rasterio
    from rasterio.features import shapes
    from rasterio.warp import transform_geom
    from scipy.ndimage import label
    if not np.isfinite(threshold) or not 0<threshold or type(min_pixels) is not int or not 1<=min_pixels<=100000:
        raise ValueError("Provide positive threshold and valid minimum region size.")
    if type(max_regions) is not int or not 1<=max_regions<=10000:
        raise ValueError("Invalid vector feature limit.")
    path=Path(geojson_path)
    if path.exists() or path.is_symlink() or path.suffix.lower()!=".geojson":
        raise AnalyticsError("Output must be a new GeoJSON path.")
    with rasterio.open(local_tiff(difference)) as src:
        if src.count!=1 or not src.crs:
            raise AnalyticsError("Change regions require a single-band georeferenced change raster.")
        bound_pixels(src.width,src.height,4_000_000)
        data=src.read(1,masked=True).astype("float32").filled(np.nan)
        valid=np.isfinite(data)&(src.dataset_mask()>0)
        count=int(valid.sum())
        if not count:
            raise AnalyticsError("No comparable cells.")
        classes=np.zeros(src.shape,dtype="int16")
        features=[]
        for sign in (-1,1):
            ids,n=label(valid&(sign*data>=threshold))
            sizes=np.bincount(ids.ravel())
            keep=sizes>=min_pixels;keep[0]=False
            selection=keep[ids]
            classes[selection]=sign
            for geom,component in shapes(ids.astype("int32"),mask=selection,transform=src.transform):
                if len(features)>=max_regions:
                    raise AnalyticsError("Change regions exceeded vector feature limit. Raise threshold or minimum size.")
                integer=int(component)
                features.append(dict(type="Feature",geometry=transform_geom(src.crs,"EPSG:4326",geom,precision=8),
                    properties=dict(direction="increase" if sign>0 else "decrease",pixels=int(sizes[integer]),
                                    threshold=float(threshold))))
        with atomic_tiff(destination,grid_profile(src,1,dtype="int16",nodata=-32768)) as out:
            out.write(np.where(valid,classes,-32768).astype("int16"),1)
            out.write_mask(valid.astype("uint8")*255)
            out.update_tags(PROCESSOR="threshold_change_regions",THRESHOLD=threshold,MIN_PIXELS=min_pixels)
    path.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent,delete=False,mode="w",suffix=".geojson") as f:
            temp=Path(f.name)
            json.dump(dict(type="FeatureCollection",features=features),f,allow_nan=False)
        try:
            os.link(temp,path)
        finally:
            temp.unlink(missing_ok=True)
    except Exception:
        Path(destination).unlink(missing_ok=True)
        raise
    changed=int(np.count_nonzero(classes))
    return ChangeResult(Path(destination),path,len(features),changed,count,changed/count)
