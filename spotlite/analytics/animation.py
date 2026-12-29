"""Fixed-grid, anchor-registered temporal animations of observed RGB imagery.

Registration is independent per capture (never chained), and failed estimates
are excluded rather than silently shown as stabilized imagery. All rendered
frames share a single coverage mask and epoch label. No synthetic inbetweens.
"""
from pathlib import Path
import math
from ..errors import AnalyticsError, ImageryError


def _estimate_transform(ref, mov, rm, mm, roi, method, max_shift):
    import numpy as np
    from .registration import estimate, estimate_affine
    x0,y0,x1,y1=roi; sl=np.s_[y0:y1,x0:x1]
    a,b=ref[sl],mov[sl]; r,m=rm[sl],mm[sl]
    limit=min(max_shift,min(a.shape)//3-1)
    if limit<2:raise AnalyticsError("Stable registration region is too small.")
    candidates=[]
    if method in ("translation","auto"):
        try:
            t=estimate(a,b,reference_mask=r,moving_mask=m,max_shift=limit,min_correlation=.40)
            mat=np.array([[1.,0.,t.dx],[0.,1.,t.dy]])
            candidates.append(("translation",t,mat))
        except AnalyticsError:pass
    if method in ("affine","auto") and min(a.shape)>=160:
        try:
            t=estimate_affine(a,b,reference_mask=r,moving_mask=m,max_shift=min(limit,min(a.shape)//5-1))
            mat=np.array(t.matrix);origin=np.array([x0,y0]);mat[:,2]+=origin-mat[:,:2]@origin
            # An affine fitted to a narrow stable ROI must also be plausible
            # over the entire displayed footprint, not just inside that ROI.
            corners=np.array([[0,0],[ref.shape[1]-1,0],[0,ref.shape[0]-1],
                              [ref.shape[1]-1,ref.shape[0]-1]],dtype=float)
            displacement=corners@mat[:,:2].T+mat[:,2]-corners
            if np.max(np.abs(displacement))<=max_shift*1.8:
                candidates.append(("affine",t,mat))
        except AnalyticsError:pass
    if not candidates:raise AnalyticsError("No reliable match on the selected stable region.")
    # Prefer translation unless affine improves correlation meaningfully.
    name,t,mat=max(candidates,key=lambda c:c[1].correlation-(.015 if c[0]=="affine" else 0))
    center=np.array([ref.shape[1]/2,ref.shape[0]/2]); dx,dy=mat[:,:2]@center+mat[:,2]-center
    return mat,dict(method=name,dx=float(dx),dy=float(dy),correlation_before=float(t.correlation_before),
                    correlation=float(t.correlation),match_overlap=float(t.overlap),
                    tie_inliers=getattr(t,"inliers",None),rmse_pixels=getattr(t,"rmse_pixels",None))


def registered_animation(sources, labels, destination, *, method="auto", reference_index=0,
                         roi=(0.,0.,1.,1.), max_shift=32, seconds=.65, size=512,
                         match_tones=False, progress=None):
    """Write synchronized before/after, raw and stabilized GIFs plus diagnostics.

    Sources must be georeferenced 8-bit RGB rasters of the same AOI. Work grid
    is the chosen anchor grid, reduced only when larger than 1024 px. A stable
    normalized ROI can exclude moving water/vehicles; the fitted transform is
    applied to the whole frame. Size affects display only. Keep source pixels
    for scientific use; interpolation and optional tone matching are visual.
    """
    import numpy as np
    import rasterio
    from affine import Affine
    from ..imagery.codecs import canvas as rgb_canvas, paste_rgb, label_rgb, resize
    from rasterio.io import MemoryFile
    from rasterio.enums import Resampling
    from ..imagery.io import local_tiff
    from ..imagery.grid import read_grid
    from ..imagery.visual import _write_image_atomic
    from .registration import _affine_sample

    sources,labels=list(sources),list(labels); count=len(sources)
    if (not 2<=count<=60 or count!=len(labels) or method not in ("none","translation","affine","auto")
        or type(reference_index) is not int or not 0<=reference_index<count or type(max_shift) is not int
        or not 2<=max_shift<=80 or type(size) is not int or not 128<=size<=512
        or type(seconds) not in (int,float) or not .2<=seconds<=5 or type(match_tones) is not bool):
        raise ValueError("Invalid animation configuration.")
    if len(roi)!=4 or any(type(v) not in (int,float) or not math.isfinite(v) or not 0<=v<=1 for v in roi) or not (roi[0]<roi[2] and roi[1]<roi[3]):
        raise ValueError("Stable ROI must be normalized left, top, right, bottom.")
    dest=Path(destination)
    if not dest.is_dir():raise ImageryError("Provide an existing output directory.")
    names=[dest/n for n in ("original.gif","stabilized.gif","comparison.gif")]
    if any(p.exists() or p.is_symlink() for p in names):raise ImageryError("Animation output already exists.")
    with rasterio.open(local_tiff(sources[reference_index])) as original:
        if not original.crs or min(original.shape)<64:raise AnalyticsError("Choose a georeferenced anchor at least 64 pixels per side.")
        scale=min(1.,1024/max(original.shape)); h,w=max(1,round(original.height*scale)),max(1,round(original.width*scale))
        transform=original.transform@Affine.scale(original.width/w,original.height/h)
        crs=original.crs
    x0,y0,x1,y1=round(roi[0]*w),round(roi[1]*h),round(roi[2]*w),round(roi[3]*h)
    if min(x1-x0,y1-y0)<32:raise AnalyticsError("Choose a larger stable registration region.")
    dw,dh=max(1,round(w*min(1,size/max(w,h)))),max(1,round(h*min(1,size/max(w,h))))
    original_frames=[];aligned_frames=[];rows=[];accepted=[];common=np.ones((h,w),bool)
    roi_slice=np.s_[y0:y1,x0:x1]
    def read(path,grid):
        with rasterio.open(local_tiff(path)) as src:
            if src.count<3 or any(t!="uint8" for t in src.dtypes[:3]):raise AnalyticsError("Select 8-bit display RGB imagery.")
            return read_grid(src,grid,(1,2,3))
    def image_preview(values,valid):
        arr=np.rint(np.nan_to_num(values,nan=0)).clip(0,255).astype("uint8").transpose(1,2,0)
        arr[~valid]=0
        return resize(arr,(dw,dh),"bilinear")
    def tone(values,valid,ref,ref_valid):
        usable=(valid&ref_valid)[roi_slice]
        if usable.sum()<100:return values
        out=values.copy()
        for b in range(3):
            a,z=ref[b][roi_slice][usable],values[b][roi_slice][usable]
            p,q=np.percentile(a,[10,50,90]),np.percentile(z,[10,50,90])
            gain=float(np.clip((p[2]-p[0])/max(1,q[2]-q[0]),.75,1.33));bias=float(np.clip(p[1]-q[1]*gain,-35,35))
            out[b]=values[b]*gain+bias
        return out
    with MemoryFile() as mem,mem.open(driver="GTiff",height=h,width=w,count=1,dtype="uint8",crs=crs,transform=transform) as grid:
        anchor,anchor_valid=read(sources[reference_index],grid)
        if anchor_valid.mean()<.8:raise AnalyticsError("Anchor has less than 80% valid coverage.")
        ref_gray=np.mean(anchor,axis=0)
        for i,path in enumerate(sources):
            if progress:progress(f"Registering capture {i+1}/{count} to fixed anchor")
            row=dict(index=i,label=str(labels[i])[:100]);rows.append(row)
            try:
                pixels,valid=(anchor,anchor_valid) if i==reference_index else read(path,grid)
                if (valid&anchor_valid).mean()<.75:raise AnalyticsError("Insufficient geographic overlap with the anchor.")
                if i==reference_index or method=="none":
                    warped,wm=pixels,valid
                    row.update(method="anchor" if i==reference_index else "grid-only",dx=0.,dy=0.)
                else:
                    mat,report=_estimate_transform(ref_gray,np.mean(pixels,axis=0),anchor_valid,valid,
                                                   (x0,y0,x1,y1),method,max_shift)
                    warped=np.stack([_affine_sample(b,mat,cval=np.nan) for b in pixels])
                    wm=(_affine_sample(valid.astype("uint8"),mat,order=0)>0)&np.isfinite(warped).all(axis=0)
                    row.update(report,matrix=mat.tolist())
                frame_common=valid&wm&anchor_valid
                if frame_common.mean()<.7:raise AnalyticsError("Aligned frame has insufficient common coverage.")
                # Exclude frames which would remove too much common coverage.
                if (common&frame_common).mean()<.65:raise AnalyticsError("Frame would reduce animation common coverage below 65%.")
                common &= frame_common
                matched=tone(warped,wm,anchor,anchor_valid) if match_tones and method!="none" else warped
                original_frames.append(image_preview(pixels,valid));aligned_frames.append(image_preview(matched,wm))
                accepted.append(i);row.update(status="included",coverage=float(frame_common.mean()))
            except (AnalyticsError,ImageryError) as exc:
                row.update(status="excluded",reason=str(exc)[:160])
    if len(accepted)<2:raise AnalyticsError("Fewer than two overlapping captures passed registration. Choose a different anchor/ROI or better imagery.")
    # Draw the same stationary mask on every frame and both comparisons, so
    # disappearing border pixels cannot masquerade as temporal change.
    mask=resize(common.astype("uint8")*255,(dw,dh),"nearest")
    def panel(im,label,title):
        import re
        canvas=rgb_canvas(dw,dh+44,(12,21,24));paste_rgb(canvas,im,(0,18),mask)
        label=re.sub(r"\.\d+(?:Z|\+00:00)$"," UTC",str(label)).replace("T"," ").replace("+00:00"," UTC").replace("Z"," UTC") if re.match(r"^\d{4}-\d{2}-\d{2}T",str(label)) else str(label)
        label_rgb(canvas,title,(5,1),(182,220,211));label_rgb(canvas,label[:62],(5,dh+21))
        return canvas
    raw=[];steady=[];compare=[]
    for i,a,b in zip(accepted,original_frames,aligned_frames):
        r=panel(a,labels[i],"Grid only");s=panel(b,labels[i],("Co-registered + tone matched" if match_tones else "Co-registered") if method!="none" else "Grid only")
        c=rgb_canvas(2*dw+6,dh+44,(35,54,58));paste_rgb(c,r,(0,0));paste_rgb(c,s,(dw+6,0))
        raw.append(r);steady.append(s);compare.append(c)
    if progress:progress("Encoding synchronized animations")
    written=[]
    try:
        for frames,path in zip((raw,steady,compare),names):
            _write_image_atomic(frames[0],path,format="GIF",save_all=True,append_images=frames[1:],
                                duration=round(seconds*1000),loop=0,optimize=False,disposal=2)
            written.append(path)
    except Exception:
        for p in written:p.unlink(missing_ok=True)
        raise
    return dict(method=method,reference_index=reference_index,frame_count=len(accepted),requested=count,
                excluded=count-len(accepted),common_coverage=float(common.mean()),grid_shape=[h,w],
                display_shape=[dh,dw],roi=list(roi),match_tones=match_tones,seconds=seconds,rows=rows)
