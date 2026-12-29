"""Display transformations and temporal evidence artifacts."""
from pathlib import Path
import tempfile
import os
from .io import atomic_tiff, local_tiff, bound_pixels
from .grid import grid_profile, read_grid
from ..errors import ImageryError


def false_color(source, destination, *, bands=(3,2,1), lower=2., upper=98.):
    """Display-only RGB mapping and independent percentile stretch."""
    import numpy as np
    import rasterio
    if len(bands)!=3 or len(set(bands))!=3 or not 0<=lower<upper<=100:
        raise ValueError("Select three distinct 1-based bands and ordered percentiles.")
    with rasterio.open(local_tiff(source)) as r:
        bound_pixels(r.width,r.height,8_000_000)
        if any(type(i) is not int or not 1<=i<=r.count for i in bands):
            raise ValueError("Band index out of range.")
        raw=r.read(bands,masked=True).astype("float32").filled(np.nan)
        valid=(r.dataset_mask()>0)&np.isfinite(raw).all(axis=0)
        if not valid.any():raise ImageryError("No valid pixels.")
        rgb=np.zeros(raw.shape,dtype="uint8")
        limits=[]
        for i,arr in enumerate(raw):
            lo,hi=np.percentile(arr[valid],[lower,upper]);limits.append([float(lo),float(hi)])
            if hi>lo:rgb[i,valid]=np.rint(np.clip((arr[valid]-lo)/(hi-lo)*255,0,255)).astype("uint8")
        with atomic_tiff(destination,grid_profile(r,3,dtype="uint8")) as out:
            out.write(rgb);out.write_mask(valid.astype("uint8")*255)
            out.update_tags(PROCESSOR="display_false_color",RGB_BANDS=",".join(map(str,bands)),
                            STRETCH=str(limits),QUANTITATIVE="false")
    return Path(destination)


def pansharpen(rgb, pan, destination, *, bands=(1,2,3), pan_band=1):
    """Simple experimental Brovey display fusion (not calibrated reflectance)."""
    import numpy as np
    import rasterio
    with rasterio.open(local_tiff(rgb)) as source,rasterio.open(local_tiff(pan)) as ref:
        if len(bands)!=3 or len(set(bands))!=3 or not 1<=pan_band<=ref.count:
            raise ValueError("Choose three distinct RGB bands and one panchromatic band.")
        color,valid=read_grid(source,ref,bands)
        p=ref.read(pan_band,masked=True).astype("float32").filled(np.nan)
        mean=color.mean(axis=0)
        valid &= (ref.dataset_mask()>0)&np.isfinite(p)&(mean>0)&(p>=0)
        if not valid.any():raise ImageryError("No common valid RGB/panchromatic evidence.")
        # Match PAN luminance median before injecting contrast. Not a physical
        # multispectral reconstruction; do not use this for spectral indices.
        factor=float(np.median(mean[valid])/max(np.median(p[valid]),1e-8))
        ratio=np.zeros(ref.shape,dtype="float32")
        np.divide(p*factor,mean,out=ratio,where=valid)
        fused=np.where(valid[None],color*ratio[None],np.nan).astype("float32")
        with atomic_tiff(destination,grid_profile(ref,3,nodata=float("nan"))) as out:
            out.write(fused);out.write_mask(valid.astype("uint8")*255)
            out.update_tags(PROCESSOR="brovey_display_fusion",QUANTITATIVE="false")
    return Path(destination)


def preview_rgb(path, size=512):
    """Bounded RGB preview. Float display products use 0–255, not a false per-tile stretch."""
    import numpy as np
    import rasterio
    from .codecs import PreviewImage
    from rasterio.enums import Resampling
    with rasterio.open(local_tiff(path)) as r:
        scale=min(1,size/max(r.shape))
        h,w=max(1,round(r.height*scale)),max(1,round(r.width*scale))
        bands=(1,2,3) if r.count>=3 else (1,)
        method=Resampling.nearest if r.tags().get("PROCESSOR") in ("threshold_change_regions","observation_count") else Resampling.average
        pix=r.read(bands,out_shape=(len(bands),h,w),resampling=method).astype("float32")
        mask=r.dataset_mask(out_shape=(h,w),resampling=Resampling.nearest)>0
        mask &= np.isfinite(pix).all(axis=0)
        if r.count<3:
            data=pix[0]
            if r.tags().get("PROCESSOR") in ("signed_difference","threshold_change_regions"):
                extent=float(r.tags().get("DISPLAY_RANGE") or (max(1,float(np.percentile(np.abs(data[mask]),98))) if mask.any() else 1))
                amount=np.clip(np.abs(data)/extent,0,1)
                pos=data>0
                rgb=np.stack([np.where(pos,35+215*amount,35*(1-amount)),
                              35+95*amount,np.where(pos,35*(1-amount),35+215*amount)])
            elif r.tags().get("PROCESSOR")=="observation_count":
                extent=max(1,float(np.max(data[mask]))) if mask.any() else 1
                amount=np.clip(data/extent,0,1)
                rgb=np.stack([10+55*amount,25+205*amount,40+150*amount])
            else:
                lo,hi=np.percentile(data[mask],[2,98]) if mask.any() else (0,1)
                val=np.clip((data-lo)/max(hi-lo,1e-8)*255,0,255)
                rgb=np.repeat(val[None],3,axis=0)
        else:rgb=pix
        rgb=np.nan_to_num(rgb,nan=0,posinf=255,neginf=0).clip(0,255).astype("uint8")
        rgba=np.dstack((rgb.transpose(1,2,0),mask.astype("uint8")*255))
        return PreviewImage(rgba)


def _write_image_atomic(image, destination, **kwargs):
    dest=Path(destination)
    dest.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    if dest.exists() or dest.is_symlink():raise ImageryError("Output exists.")
    with tempfile.NamedTemporaryFile(dir=dest.parent,suffix=dest.suffix,delete=False) as f:temp=Path(f.name)
    try:
        from .codecs import encode_gif, encode_image
        if kwargs.pop("format", "PNG") == "GIF":
            frames = [image, *kwargs.pop("append_images", [])]
            payload = encode_gif(frames, duration=kwargs["duration"], loop=kwargs.get("loop", 0))
        else:
            payload = encode_image(image, "PNG")
        temp.write_bytes(payload)
        os.link(temp,dest)
    finally:temp.unlink(missing_ok=True)
    return dest


def contact_sheet(sources, labels, destination, *, columns=5, tile_size=200):
    from .codecs import canvas as rgb_canvas, paste_rgb, label_rgb
    sources,labels=list(sources),list(labels)
    if not 1<=len(sources)<=150 or len(sources)!=len(labels) or not 2<=columns<=10 or not 80<=tile_size<=400:
        raise ValueError("Invalid contact sheet dimensions/count.")
    rows=(len(sources)+columns-1)//columns
    height=tile_size+36
    if columns*tile_size*rows*height>40_000_000:raise ImageryError("Contact sheet output exceeds pixel budget.")
    canvas=rgb_canvas(columns*tile_size,rows*height,(22,30,34))
    for i,(path,label) in enumerate(zip(sources,labels)):
        im=preview_rgb(path,tile_size)
        x,y=i%columns*tile_size,i//columns*height
        paste_rgb(canvas, im.pixels, (x+(tile_size-im.width)//2,y+(tile_size-im.height)//2))
        label_rgb(canvas, str(label)[:40], (x+5,y+tile_size+6), (226,236,237))
    return _write_image_atomic(canvas,destination,format="PNG")


def animation(sources, labels, destination, *, seconds=.6, size=384):
    from .codecs import canvas as rgb_canvas, paste_rgb, label_rgb
    sources,labels=list(sources),list(labels)
    if not 2<=len(sources)<=60 or len(sources)!=len(labels) or not .2<=seconds<=5 or not 128<=size<=512:
        raise ValueError("Invalid animation count, size or timing.")
    frames=[]
    for p,label in zip(sources,labels):
        im=preview_rgb(p,size);canvas=rgb_canvas(size,size+28,(17,24,29))
        paste_rgb(canvas, im.pixels, ((size-im.width)//2,(size-im.height)//2))
        label_rgb(canvas, str(label)[:52], (7,size+6))
        frames.append(canvas)
    return _write_image_atomic(frames[0],destination,format="GIF",save_all=True,append_images=frames[1:],
                               duration=int(seconds*1000),loop=0,optimize=False)
