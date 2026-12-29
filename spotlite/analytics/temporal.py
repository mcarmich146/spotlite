"""Registered, radiometrically normalized local change screening of RGB chips.

A transparent triage score for time-series exploration, not a phase classifier.
Compare a fixed reference to later or earlier acquisitions of the same ground.
Each acquisition can abstain independently rather than manufacturing a result.
"""
from ..errors import AnalyticsError, ImageryError
from ..imagery.io import bound_pixels,local_tiff
from ..imagery.grid import read_grid
from .cloud import screen
from .registration import estimate


def scan(reference, sources, *, roi=(.25,.25,.75,.75), threshold=15., max_shift=24, min_pixels=16):
    """Return per-frame change fractions in an ROI and surrounding background.

    ROI is (left, top, right, bottom) as normalized reference pixel fractions.
    RGB radiometry is matched robustly on the surrounding background. Detect
    contiguous mean RGB residuals above the threshold and background noise.
    All measurements are display-sample units, not calibrated reflectance.
    No physical change / activity attribution is implied.
    """
    import numpy as np
    import rasterio
    from scipy.ndimage import shift,gaussian_filter,label,binary_erosion
    sources=list(sources)
    if not 1<=len(sources)<=60 or len(roi)!=4 or any(type(x) not in (float,int) or not np.isfinite(x) for x in roi):
        raise ValueError("Choose 1–60 image chips and a normalized ROI.")
    x0,y0,x1,y1=roi
    if not (0<=x0<x1<=1 and 0<=y0<y1<=1 and .02<=(x1-x0)*(y1-y0)<=.6):
        raise ValueError("ROI must cover 2–60% of reference with normalized corners.")
    if not 1<=threshold<=100 or type(max_shift) is not int or not 2<=max_shift<=80 or type(min_pixels) is not int or not 4<=min_pixels<=10000:
        raise ValueError("Invalid change screening parameters.")
    rows=[]
    with rasterio.open(local_tiff(reference)) as ref:
        bound_pixels(ref.width,ref.height,1_500_000)
        if ref.count!=3 or any(t!="uint8" for t in ref.dtypes) or not ref.crs or min(ref.shape)<100:
            raise AnalyticsError("Local temporal change requires a georeferenced 8-bit RGB reference chip at least 100 px wide/high.")
        if max_shift>=min(ref.shape)//3:
            raise AnalyticsError("Maximum shift is excessive for the reference chip.")
        if screen(reference)["status"]!="clear":
            raise AnalyticsError("Reference did not pass local cloud/coverage screening.")
        base=ref.read().astype("float32");rm=(ref.dataset_mask()>0)&np.isfinite(base).all(axis=0)
        base_gray=base.mean(axis=0)
        roi_mask=np.zeros(ref.shape,bool)
        roi_mask[round(y0*ref.height):round(y1*ref.height),round(x0*ref.width):round(x1*ref.width)]=True
        for i,path in enumerate(sources):
            row=dict(index=i,status="unknown",change_fraction=None,background_fraction=None)
            try:
                with rasterio.open(local_tiff(path)) as r:
                    if r.count!=3 or any(t!="uint8" for t in r.dtypes) or not r.crs or min(r.shape)<100:
                        row.update(reason="Incompatible or coarse RGB chip.");rows.append(row);continue
                    qc=screen(path);row["screen"]=qc
                    if qc["status"]!="clear":
                        row.update(reason="Local cloud / coverage screen excluded this frame.");rows.append(row);continue
                    moving,mm=read_grid(r,ref,(1,2,3),max_pixels=1_500_000)
                est=estimate(base_gray,moving.mean(axis=0),reference_mask=rm,moving_mask=mm,
                             max_shift=max_shift,min_correlation=.35)
                aligned=np.stack([shift(b,(est.dy,est.dx),order=1,mode="constant",cval=np.nan) for b in moving])
                valid=binary_erosion(rm&np.isfinite(aligned).all(axis=0),iterations=2)
                inside=valid&roi_mask;outside=valid&~roi_mask
                row.update(dx=est.dx,dy=est.dy,correlation=est.correlation,correlation_before=est.correlation_before,
                           valid_fraction=float(valid.mean()))
                if inside.sum()<.7*roi_mask.sum() or outside.sum()<.5*(~roi_mask).sum():
                    row.update(reason="Insufficient valid ROI or background after registration.");rows.append(row);continue
                # Independent robust affine tone mapping on the background
                # only prevents a new bright clearing from setting its own scale.
                adjusted=np.empty_like(aligned)
                for b in range(3):
                    a=base[b,outside];m=aligned[b,outside]
                    aq=np.percentile(a,[25,50,75]);mq=np.percentile(m,[25,50,75])
                    gain=float(np.clip((aq[2]-aq[0])/max(mq[2]-mq[0],1),.5,2))
                    bias=float(np.clip(aq[1]-gain*mq[1],-80,80))
                    adjusted[b]=np.clip(aligned[b]*gain+bias,0,255)
                error=np.abs(adjusted-base).mean(axis=0)
                error=gaussian_filter(np.where(valid,error,0),1.4)
                bg=error[outside];median=float(np.median(bg));mad=float(np.median(np.abs(bg-median)))
                cutoff=max(float(threshold),median+3*1.4826*mad)
                ids,_=label(valid&(error>=cutoff))
                sizes=np.bincount(ids.ravel());keep=sizes>=min_pixels;keep[0]=False
                changed=keep[ids]
                roi_fraction=float(changed[inside].mean());bg_fraction=float(changed[outside].mean())
                row.update(status="measured",change_fraction=roi_fraction,background_fraction=bg_fraction,
                           excess_fraction=max(0.,roi_fraction-bg_fraction),threshold=cutoff,
                           roi_mean_residual=float(error[inside].mean()),background_mean_residual=float(bg.mean()))
            except (AnalyticsError,ImageryError,ValueError):
                row.update(reason="Alignment or input quality check was inconclusive.")
            rows.append(row)
    return dict(roi=list(roi),rows=rows,method="registered_background_normalized_rgb_residual",
                notice="Relative display-image change candidates, not verified activity or phase transitions. Cloud, terrain, illumination and residual misalignment can affect results.")
