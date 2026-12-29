"""Residual image-to-image translation after geospatial reprojection.

This intentionally rejects ambiguous matches rather than silently warping imagery.
A positive dx/dy shifts the moving pixels right/down on the reference grid.
"""
from dataclasses import dataclass
from pathlib import Path
from ..imagery.io import local_tiff, atomic_tiff, bound_pixels
from ..errors import AnalyticsError


@dataclass(frozen=True)
class Registration:
    dx: float
    dy: float
    peak_ratio: float
    overlap: float
    correlation: float
    correlation_before: float
    output: Path | None = None


def estimate(reference, moving, *, reference_mask=None, moving_mask=None, max_shift=32,
             min_peak_ratio=1.25, min_correlation=.35):
    """Estimate sub-pixel translation using bounded phase correlation and validation."""
    import numpy as np
    from scipy.ndimage import gaussian_filter, shift
    ref, mov = np.asarray(reference, dtype="float32"), np.asarray(moving, dtype="float32")
    if ref.ndim != 2 or ref.shape != mov.shape or min(ref.shape) < 32:
        raise AnalyticsError("Registration requires matching two-dimensional images, at least 32×32.")
    bound_pixels(ref.shape[1], ref.shape[0], 4_000_000)
    if type(max_shift) is not int or not 1 <= max_shift < min(ref.shape)//3:
        raise ValueError("max_shift must be less than one-third of the shortest image side.")
    rm = np.isfinite(ref) if reference_mask is None else np.asarray(reference_mask, bool) & np.isfinite(ref)
    mm = np.isfinite(mov) if moving_mask is None else np.asarray(moving_mask, bool) & np.isfinite(mov)
    if rm.mean() < .5 or mm.mean() < .5:
        raise AnalyticsError("Insufficient valid pixels for registration.")

    def prep(arr, valid):
        v = np.where(valid, arr, np.median(arr[valid]))
        v = v - gaussian_filter(v, 3)
        if v[valid].std() < 1e-5:
            raise AnalyticsError("Image has insufficient texture for registration.")
        return v * valid

    a, b = prep(ref, rm), prep(mov, mm)
    window = np.outer(np.hanning(ref.shape[0]), np.hanning(ref.shape[1]))
    cross = np.fft.fft2(a*window) * np.conj(np.fft.fft2(b*window))
    cross /= np.maximum(np.abs(cross), 1e-10)
    corr = np.fft.fftshift(np.fft.ifft2(cross).real)
    cy, cx = [n//2 for n in corr.shape]
    roi = corr[cy-max_shift:cy+max_shift+1, cx-max_shift:cx+max_shift+1]
    iy, ix = np.unravel_index(np.argmax(roi), roi.shape)
    peak = float(roi[iy, ix])
    if iy in (0, roi.shape[0]-1) or ix in (0, roi.shape[1]-1):
        raise AnalyticsError("Registration peak is on the maximum-shift boundary.")
    second = roi.copy()
    second[max(0, iy-2):iy+3, max(0, ix-2):ix+3] = -np.inf
    ratio = peak/max(float(second.max()), 1e-10)
    if ratio < min_peak_ratio:
        raise AnalyticsError("Registration is ambiguous (weak peak separation).")

    def sub(left, middle, right):
        den = left-2*middle+right
        return float(np.clip(.5*(left-right)/den, -.5, .5)) if abs(den)>1e-10 else 0.

    dx = ix-max_shift+sub(roi[iy,ix-1], peak, roi[iy,ix+1])
    dy = iy-max_shift+sub(roi[iy-1,ix], peak, roi[iy+1,ix])
    shifted = shift(b, (dy, dx), order=1, mode="constant", cval=0)
    valid = rm & (shift(mm.astype("uint8"), (dy, dx), order=0, mode="constant", cval=0) > 0)
    overlap = float(valid.mean())

    def score(x, y, mask):
        if mask.sum() < 100 or x[mask].std() < 1e-5 or y[mask].std() < 1e-5:
            return 0.
        return float(np.corrcoef(x[mask], y[mask])[0, 1])

    after, before = score(a, shifted, valid), score(a, b, rm & mm)
    if overlap < .5 or after < min_correlation or after + .02 < before:
        raise AnalyticsError("Registration failed overlap/correlation checks.")
    return Registration(dx, dy, ratio, overlap, after, before)


def coregister(reference, moving, destination, *, reference_band=1, moving_band=1, max_shift=32):
    """Reproject moving to reference grid, estimate shift, and write all moving bands.
    Current implementation is for chips (up to 4 megapixels, max 16 bands).
    """
    import numpy as np
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.warp import reproject
    from scipy.ndimage import shift
    with rasterio.open(local_tiff(reference)) as ref, rasterio.open(local_tiff(moving)) as src:
        if not ref.crs or not src.crs:
            raise AnalyticsError("Both inputs must have a CRS.")
        bound_pixels(ref.width, ref.height, 4_000_000)
        if src.count > 16 or not 1 <= reference_band <= ref.count or not 1 <= moving_band <= src.count:
            raise AnalyticsError("Invalid registration band or excessive band count.")
        if min(ref.width, ref.height) < 32:
            raise AnalyticsError("Registration requires images larger than 32 px.")
        grid = dict(src_transform=src.transform, src_crs=src.crs,
                    dst_transform=ref.transform, dst_crs=ref.crs)
        # Reproject the mask separately; do not treat legitimate zero samples as missing.
        bound_pixels(src.width, src.height, 25_000_000)
        source_mask = src.dataset_mask()
        target_mask = np.zeros(ref.shape, dtype="uint8")
        reproject(source_mask, target_mask, **grid, resampling=Resampling.nearest)

        def project(band):
            result = np.full(ref.shape, np.nan, dtype="float32")
            raw = src.read(band, masked=True).astype("float32").filled(np.nan)
            raw[source_mask == 0] = np.nan
            reproject(raw, result, **grid, src_nodata=np.nan, dst_nodata=np.nan, resampling=Resampling.bilinear)
            return result

        estimation = estimate(ref.read(reference_band, masked=True).astype("float32").filled(np.nan),
                              project(moving_band), moving_mask=target_mask>0, max_shift=max_shift)
        output_mask = shift(target_mask, (estimation.dy, estimation.dx), order=0, mode="constant", cval=0)>0
        profile = dict(driver="GTiff", width=ref.width, height=ref.height, count=src.count,
                       dtype="float32", nodata=float("nan"), crs=ref.crs, transform=ref.transform,
                       tiled=True, blockxsize=256, blockysize=256, compress="deflate")
        with atomic_tiff(destination, profile) as out:
            for band in range(1, src.count+1):
                data = shift(project(band), (estimation.dy, estimation.dx), order=1, mode="constant", cval=np.nan)
                data[~output_mask] = np.nan
                output_mask &= np.isfinite(data)
                out.write(data, band)
            out.write_mask(output_mask.astype("uint8")*255)
            out.scales = src.scales
            out.offsets = src.offsets
            out.update_tags(PROCESSOR="phase_correlation_translation", DX_PIXELS=estimation.dx, DY_PIXELS=estimation.dy,
                            PEAK_RATIO=estimation.peak_ratio, CORRELATION=estimation.correlation,
                            OVERLAP=estimation.overlap)
    return Registration(**{**estimation.__dict__, "output": Path(destination)})


@dataclass(frozen=True)
class AffineRegistration:
    """Forward moving-to-reference transform in pixel x/y coordinates."""
    matrix: tuple
    dx: float
    dy: float
    ties: int
    inliers: int
    rmse_pixels: float
    overlap: float
    correlation: float
    correlation_before: float
    points: tuple
    output: Path | None = None


def _affine_sample(array, matrix, *, order=1, cval=0):
    import numpy as np
    from scipy.ndimage import affine_transform
    forward=np.asarray(matrix,dtype="float64")
    inverse=np.linalg.inv(forward[:,:2])
    offset=-inverse@forward[:,2]
    # scipy arrays are (row=y, column=x); matrix coordinates are (x,y).
    flip=np.array([[0.,1.],[1.,0.]])
    return affine_transform(array,flip@inverse@flip,flip@offset,order=order,
                            mode="constant",cval=cval,prefilter=False)


def estimate_affine(reference, moving, *, reference_mask=None, moving_mask=None, max_shift=32):
    """Robust affine refinement using a spatial grid of independent phase ties.

    Fits image-plane translation, slight rotation, scale and shear. A bounded
    RANSAC rejects inconsistent ties; the result must pass overlap and residual
    correlation checks. Not terrain/RPC correction or absolute geolocation.
    """
    import numpy as np
    from scipy.ndimage import gaussian_filter
    a,b=np.asarray(reference,dtype="float32"),np.asarray(moving,dtype="float32")
    if a.ndim!=2 or a.shape!=b.shape or min(a.shape)<160:
        raise AnalyticsError("Affine estimation needs matching chips at least 160 px on each side.")
    bound_pixels(a.shape[1],a.shape[0],4_000_000)
    if type(max_shift) is not int or not 2<=max_shift<min(a.shape)//5:
        raise ValueError("Affine max_shift must be 2 to less than a fifth of the shortest side.")
    rm=np.isfinite(a) if reference_mask is None else np.asarray(reference_mask,bool)&np.isfinite(a)
    mm=np.isfinite(b) if moving_mask is None else np.asarray(moving_mask,bool)&np.isfinite(b)
    if rm.mean()<.5 or mm.mean()<.5:raise AnalyticsError("Insufficient affine overlap.")
    side=min(256,max(80,min(a.shape)//3),min(a.shape)-1)
    local_shift=min(max_shift,side//3-1)
    half=side//2
    ys=np.unique(np.linspace(half,a.shape[0]-side+half,5).astype(int))
    xs=np.unique(np.linspace(half,a.shape[1]-side+half,5).astype(int))
    ties=[]
    for y in ys:
        for x in xs:
            w=(slice(y-half,y-half+side),slice(x-half,x-half+side))
            try:
                est=estimate(a[w],b[w],reference_mask=rm[w],moving_mask=mm[w],
                             max_shift=local_shift,min_peak_ratio=1.15,min_correlation=.4)
            except AnalyticsError:
                continue
            ties.append((float(x-est.dx),float(y-est.dy),float(x),float(y),float(est.correlation)))
    if len(ties)<6:raise AnalyticsError("Too few reliable affine tie points.")
    data=np.array(ties); design=np.column_stack((data[:,:2],np.ones(len(data))))
    target=data[:,2:4]
    rng=np.random.default_rng(42)
    best=None
    for _ in range(240):
        ids=rng.choice(len(data),3,replace=False)
        if np.linalg.matrix_rank(design[ids])<3:continue
        fit=np.linalg.lstsq(design[ids],target[ids],rcond=None)[0]
        distance=np.linalg.norm(design@fit-target,axis=1)
        good=distance<1.6
        if good.sum()<6:continue
        score=(int(good.sum()),-float(np.median(distance[good])))
        if best is None or score>best[0]:best=(score,good)
    if best is None or best[1].sum()<max(6,int(.5*len(data))):
        raise AnalyticsError("Affine tie points do not agree spatially.")
    good=best[1]
    fit=np.linalg.lstsq(design[good],target[good],rcond=None)[0].T
    residual=np.linalg.norm(design@fit.T-target,axis=1)
    good=residual<1.6
    if good.sum()<6:raise AnalyticsError("Too few affine inliers after refinement.")
    fit=np.linalg.lstsq(design[good],target[good],rcond=None)[0].T
    residual=np.linalg.norm(design@fit.T-target,axis=1)
    singular=np.linalg.svd(fit[:,:2],compute_uv=False)
    if (np.linalg.det(fit[:,:2])<=0 or singular.min()<.85 or singular.max()>1.15 or
            np.ptp(data[good,0])<a.shape[1]*.3 or np.ptp(data[good,1])<a.shape[0]*.3):
        raise AnalyticsError("Affine solution is implausible or tie points are poorly distributed.")
    corners=np.array([[0,0],[a.shape[1]-1,0],[0,a.shape[0]-1],[a.shape[1]-1,a.shape[0]-1]],dtype=float)
    displacement=np.column_stack((corners,np.ones(4)))@fit.T-corners
    if np.max(np.abs(displacement))>max_shift*1.8:
        raise AnalyticsError("Affine distortion exceeds safe corner displacement.")
    def high(arr,valid):
        filled=np.where(valid,arr,np.median(arr[valid]))
        return (filled-gaussian_filter(filled,3))*valid
    ha,hb=high(a,rm),high(b,mm)
    aligned=_affine_sample(hb,fit)
    valid=rm&(_affine_sample(mm.astype("uint8"),fit,order=0)>0)
    def corr(x,y,m):
        if m.sum()<100 or min(x[m].std(),y[m].std())<1e-5:return 0.
        return float(np.corrcoef(x[m],y[m])[0,1])
    after,before=corr(ha,aligned,valid),corr(ha,hb,rm&mm)
    if valid.mean()<.5 or after<.45 or after+.015<before:
        raise AnalyticsError("Affine registration failed final overlap/correlation check.")
    center=np.array([a.shape[1]/2,a.shape[0]/2,1.])
    dx,dy=fit@center-center[:2]
    points=tuple(dict(moving_x=float(row[0]),moving_y=float(row[1]),reference_x=float(row[2]),reference_y=float(row[3]),
                      correlation=float(row[4]),inlier=bool(ok),residual_pixels=float(err))
                 for row,ok,err in zip(data,good,residual))
    return AffineRegistration(matrix=tuple(tuple(float(v) for v in r) for r in fit),dx=float(dx),dy=float(dy),
        ties=len(data),inliers=int(good.sum()),rmse_pixels=float(np.sqrt(np.mean(residual[good]**2))),
        overlap=float(valid.mean()),correlation=after,correlation_before=before,points=points)


def coregister_affine(reference,moving,destination,*,reference_band=1,moving_band=1,max_shift=32):
    """Reproject moving then quality-gate a robust affine image-plane fit."""
    import numpy as np
    import rasterio
    from ..imagery.grid import read_grid,grid_profile
    with rasterio.open(local_tiff(reference)) as ref,rasterio.open(local_tiff(moving)) as src:
        if not 1<=reference_band<=ref.count or not 1<=moving_band<=src.count:
            raise ValueError("Invalid registration band.")
        values,valid=read_grid(src,ref)
        a=ref.read(reference_band,masked=True).astype("float32").filled(np.nan)
        result=estimate_affine(a,values[moving_band-1],moving_mask=valid,max_shift=max_shift)
        outmask=_affine_sample(valid.astype("uint8"),result.matrix,order=0)>0
        with atomic_tiff(destination,grid_profile(ref,src.count,nodata=float("nan"))) as dst:
            for i,band in enumerate(values,1):
                shifted=_affine_sample(band,result.matrix,cval=np.nan)
                shifted[~outmask]=np.nan
                outmask &= np.isfinite(shifted)
                dst.write(shifted,i)
            dst.write_mask(outmask.astype("uint8")*255)
            dst.scales=src.scales;dst.offsets=src.offsets
            dst.update_tags(PROCESSOR="robust_affine_phase_ties",AFFINE_MATRIX=str(result.matrix),
                            TIE_INLIERS=result.inliers,TIE_RMSE_PIXELS=result.rmse_pixels,CORRELATION=result.correlation)
    return AffineRegistration(**{**result.__dict__,"output":Path(destination)})
