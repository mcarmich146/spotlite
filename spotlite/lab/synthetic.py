"""Deterministic, entirely generated RGB exercise data. No archive, keys or locations."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
from rasterio.transform import from_origin
from scipy.ndimage import gaussian_filter, shift, affine_transform

from .stage import _asset, _write_tiff
from .store import write_json
from ..errors import ImageryError


def stage_synthetic(root):
    root = Path(root).resolve()
    if root.exists():
        raise ImageryError("Choose a new demo directory; existing assets are never overwritten.")
    root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="spotlite-synthetic-", dir=root.parent) as temp:
        stage = Path(temp) / "dataset"
        stage.mkdir()
        assets, frames = [], []
        size = 768
        rng = np.random.default_rng(57)
        y, x = np.indices((size, size))
        texture = gaussian_filter(rng.normal(size=(size, size)), 2) * 42
        small = rng.normal(size=(size, size)) * 4
        bands = (54, 110, 46)
        rgb = np.stack([b + texture + small + 12*np.sin(x/25 + y/31) for b in bands])
        # Stylized fictional field boundaries, path, and vegetation. No source data.
        rgb[:, np.abs(y - (.36*x + 130)) < 6] = np.array([140,126,97])[:,None]
        rgb[:, (x < 180) & (y > 395)] += 15
        rgb = np.clip(rgb, 0, 255).astype("uint8")
        mask = np.ones((size, size), dtype=bool)
        transform = from_origin(500000, 5000000, .7, .7)
        crs = "EPSG:32610"  # arbitrary exercise grid, not a real observed location
        def add(id, image, label, *, transform_=transform, mask_=mask, group="local", **extra):
            path = stage / f"{id}.tif"
            _write_tiff(path, image, mask_, transform_, crs, {"PROVENANCE":"Entirely fictional generated exercise raster"})
            assets.append(_asset(stage,id,path,label,group=group,source="Synthetic",complete=True,
                                 provenance="Generated exercise pixels; no satellite capture",**extra))
            return id
        ref = add("reg-reference", rgb, "Synthetic reference", group="registration")
        moved = shift(rgb.astype("float32"),(0,-5.5,7.25),order=1,mode="constant",cval=0)
        mm = shift(mask.astype("uint8"),(-5.5,7.25),order=0,mode="constant",cval=0)>0
        moving = add("reg-moving", np.uint8(np.clip(moved,0,255)), "Injected x/y shift", mask_=mm, group="registration")
        matrix=np.array([[1.004,.012],[-.015,.996]])
        c=np.array([size/2,size/2]); offset=c-matrix@c+np.array([3.,-5.])
        warped=np.stack([affine_transform(b.astype("float32"),matrix,offset,order=1,mode="constant",cval=0) for b in rgb])
        wm=affine_transform(mask.astype("uint8"),matrix,offset,order=0,mode="constant",cval=0)>0
        affine=add("reg-affine",np.uint8(np.clip(warped,0,255)),"Injected affine distortion",mask_=wm,group="registration")
        sr=add("sr-chip",rgb[:,:512,:512],"512 px synthetic detail chip",mask_=mask[:512,:512],group="sr")
        mosaic=[]; archive=[]
        for name,(left,top,right,bottom) in zip("abc",[(0,0,460,768),(330,0,768,460),(330,330,768,768)]):
            im=rgb[:,top:bottom,left:right]; m=mask[top:bottom,left:right]; t=transform@transform.translation(left,top)
            mosaic.append(add(f"mosaic-{name}",im,f"Controlled overlap {name.upper()}",transform_=t,mask_=m,group="mosaic"))
            archive.append(add(f"archive-{name}",im,f"Fictional tile {name.upper()}",transform_=t,mask_=m,group="archive",outcome="synthetic-demo",item_id=f"synthetic-{name}",capture="2026-01-01T12:00:00Z"))
        for i in range(5):
            image=rgb.copy()
            if i>=2:
                box=(x>290)&(x<480)&(y>290)&(y<460)
                image[:,box]=np.array([160,134,99])[:,None]+np.uint8(np.clip(texture[box]+10,0,40))[None,:]
            id=add(f"pad-{i+1:03}",image,f"Synthetic observation {i+1}",group="pad",capture=f"2026-01-{i+1:02}T12:00:00Z")
            frames.append(dict(asset=id,source="Synthetic",time=f"2026-01-{i+1:02}T12:00:00Z",complete=True,
                               spacing=.7,phase="Pre-pad" if i<2 else "Construction",confidence="exercise",
                               quality="reviewed-clear",evidence="Fictional demonstration; no field observation."))
        ids=[f["asset"] for f in frames]
        segments=[dict(first=a,last=b,start=frames[a]["time"],end=frames[b]["time"],phase=p,confidence="exercise")
                  for a,b,p in [(0,1,"Pre-pad"),(2,4,"Construction")]]
        manifest=dict(version=1,assets=assets,pad=dict(site="synthetic",region="Fictional exercise",ground_extent_m=size*.7,
            frames=frames,segments=segments,clearing=dict(first=2,lastPre=1,confirmed=3,description="Generated change; not an actual operational transition."),
            reviewed_source="Entirely generated data",complete_frames=len(frames)),
            demos=dict(synthetic=True,sr=sr,archive=archive[0],mosaic=mosaic,mosaic_temporal=mosaic,
                registration=dict(reference=ref,moving=moving,affine=affine,injected_shift=[7.25,-5.5],temporal=[ids[1],ids[3]]),
                composite=ids[:2],pad_change=[ids[1],ids[2],ids[3],ids[4]],animation=ids,
                animation_settings=dict(reference=ids[1],roi=[0,0,1,.35])))
        write_json(stage/"manifest.json",manifest)
        stage.rename(root)
    return {"assets":len(assets),"frames":len(frames),"provenance":"synthetic"}


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,default=Path("runtime/synthetic-lab"))
    a=p.parse_args(argv)
    try:
        print(json.dumps(stage_synthetic(a.output),indent=2))
    except ImageryError as exc:
        p.error(str(exc))

if __name__ == "__main__":
    main()
