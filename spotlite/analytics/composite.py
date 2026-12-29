"""Masked temporal median and observation support on an explicit reference grid."""
from dataclasses import dataclass
from pathlib import Path
from ..imagery.grid import read_grid, grid_profile
from ..imagery.io import local_tiff, atomic_tiff, bound_pixels
from ..errors import AnalyticsError


@dataclass(frozen=True)
class CompositeResult:
    output: Path
    support: Path
    used: int
    excluded: int
    valid_fraction: float
    median_observations: float


def temporal_median(sources, reference, destination, support_path, *, min_observations=2,
                    screen_clouds=False):
    """Median of same-band aligned/reprojected samples. Support raster is count.

    Selected acquisitions should represent comparable calibrated bands/visual
    processing. The heuristic screens entire RGB frames; it is not a physical
    pixel cloud mask. No implicit registration of residual errors.
    """
    import warnings
    import numpy as np
    import rasterio
    from .cloud import assess_rgb
    sources=list(sources)
    if not 2<=len(sources)<=24 or type(min_observations) is not int or not 1<=min_observations<=len(sources):
        raise ValueError("Select 2–24 inputs and a valid minimum observation count.")
    with rasterio.open(local_tiff(reference)) as ref:
        bound_pixels(ref.width,ref.height,4_000_000)
        if ref.count>8 or len(sources)*ref.count*ref.width*ref.height*4>384*1024**2:
            raise AnalyticsError("Composite exceeds the bounded memory budget. Use smaller chips or fewer frames.")
        stacks=[];excluded=0
        for path in sources:
            with rasterio.open(local_tiff(path)) as src:
                if src.count!=ref.count or tuple(src.scales)!=tuple(ref.scales) or tuple(src.offsets)!=tuple(ref.offsets):
                    raise AnalyticsError("Composite inputs must have matching band counts, scales and offsets.")
                data,mask=read_grid(src,ref)
                if screen_clouds:
                    if src.count!=3 or any(t!="uint8" for t in src.dtypes):
                        raise AnalyticsError("Cloud-screen compositing requires 8-bit display RGB.")
                    qa=assess_rgb(np.nan_to_num(data).clip(0,255).astype("uint8").transpose(1,2,0),mask)
                    if qa["status"]!="clear":
                        excluded+=1;continue
                stacks.append(data)
        if len(stacks)<min_observations:
            raise AnalyticsError("Too few usable observations after screening.")
        cube=np.stack(stacks)
        support=np.isfinite(cube).all(axis=1).sum(axis=0).astype("uint8")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore",RuntimeWarning)
            median=np.nanmedian(cube,axis=0).astype("float32")
        valid=support>=min_observations
        median[:,~valid]=np.nan
        if not valid.any():
            raise AnalyticsError("No cells meet the requested observation support.")
        with atomic_tiff(destination,grid_profile(ref,ref.count,nodata=float("nan"))) as dst:
            dst.write(median);dst.write_mask(valid.astype("uint8")*255)
            dst.scales=ref.scales;dst.offsets=ref.offsets
            dst.update_tags(PROCESSOR="temporal_median",OBSERVATIONS=len(stacks),MIN_OBSERVATIONS=min_observations)
        try:
            with atomic_tiff(support_path,grid_profile(ref,1,dtype="uint8")) as dst:
                dst.write(support,1);dst.write_mask(np.full(ref.shape,255,dtype="uint8"))
                dst.update_tags(PROCESSOR="observation_count",OBSERVATIONS=len(stacks))
        except Exception:
            Path(destination).unlink(missing_ok=True)
            raise
    return CompositeResult(Path(destination),Path(support_path),len(stacks),excluded,
                           float(valid.mean()),float(np.median(support[valid])))
