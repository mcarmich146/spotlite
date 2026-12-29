"""Screen visual and geometric quality; diagnostics, not calibrated probabilities."""
def evaluate(source, *, max_band_shift=5):
    import numpy as np
    import rasterio
    from scipy.ndimage import laplace, gaussian_filter, binary_erosion
    from rasterio.enums import Resampling
    from .cloud import assess_rgb
    from .registration import estimate
    from ..imagery.io import local_tiff
    from ..errors import AnalyticsError
    if type(max_band_shift) is not int or not 2<=max_band_shift<=12:
        raise ValueError("Band shift search must be 2–12 pixels.")
    with rasterio.open(local_tiff(source)) as r:
        if r.count<3 or any(t!="uint8" for t in r.dtypes[:3]):
            raise AnalyticsError("RGB quality diagnostics require 8-bit display RGB.")
        factor=min(1,512/max(r.shape))
        h,w=max(32,round(r.height*factor)),max(32,round(r.width*factor))
        rgb=r.read((1,2,3),out_shape=(3,h,w),resampling=Resampling.average)
        valid=r.dataset_mask(out_shape=(h,w),resampling=Resampling.nearest)>0
        values=rgb.astype("float32").mean(axis=0)
        area=binary_erosion(valid,iterations=2)
        if area.any():
            sharpness=float(laplace(gaussian_filter(values,.6))[area].var())
            contrast=float(np.percentile(values[area],95)-np.percentile(values[area],5))
        else:
            sharpness=contrast=None
        screen=assess_rgb(rgb.transpose(1,2,0),valid)
        offsets=[]
        for band,name in [(0,"red"),(2,"blue")]:
            try:
                score=estimate(rgb[1],rgb[band],reference_mask=valid,moving_mask=valid,
                               max_shift=max_band_shift,min_peak_ratio=1.2,min_correlation=.45)
                offsets.append(dict(band=name,status="estimated",dx_preview_px=score.dx,dy_preview_px=score.dy,
                                    dx_source_px=score.dx*r.width/w,dy_source_px=score.dy*r.height/h,
                                    correlation=score.correlation,peak_ratio=score.peak_ratio))
            except AnalyticsError:
                offsets.append(dict(band=name,status="inconclusive"))
        return dict(cloud=screen,sharpness_laplacian=sharpness,contrast_p95_p05=contrast,
                    preview_shape=[h,w],source_shape=[r.height,r.width],band_offsets=offsets,
                    band_alignment_warning=any(x.get("status")=="estimated" and
                         (x["dx_source_px"]**2+x["dy_source_px"]**2)**.5>1.5 for x in offsets),
                    notes="Relative sharpness at this sampling; band alignment is a texture diagnostic, not absolute geolocation.")
