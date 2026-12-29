"""Prepare private, offline demos from explicitly supplied local archive caches.

No provider calls, secrets, or licensed images are committed. Derived raster
windows retain a provenance reference to their cached NewSat acquisition.
"""
import argparse
from dataclasses import dataclass
import csv
import hashlib
import json
from math import cos, radians
from pathlib import Path
import os
import re
import shutil
import sqlite3
from contextlib import closing
import tempfile
from datetime import datetime

import numpy as np
from ..imagery.codecs import read_png_rgba
import rasterio
from rasterio.enums import Resampling
from rasterio.transform import from_bounds
from rasterio.windows import Window
from rasterio.warp import transform
from scipy.ndimage import shift, affine_transform

from ..imagery.io import atomic_tiff
from ..errors import ImageryError


STAGE_VERSION = 4


@dataclass(frozen=True)
class StageProfile:
    """Private, explicitly supplied mapping to an authorized cache and saved review."""
    outcome: str
    source_tile: str
    pad_site: str
    review_directory: str
    review_file: str
    mosaic_review_keys: tuple[str, ...]
    archive_tiles: tuple[str, ...]
    animation_frames: tuple[str, ...]
    animation_reference: str

    @classmethod
    def read(cls, path):
        data = json.loads(Path(path).read_text())
        profile = cls(**data)
        def token(value):
            return isinstance(value,str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}",value)
        if not all(token(v) for v in (profile.outcome,profile.pad_site,profile.source_tile,
                    *profile.archive_tiles,*profile.mosaic_review_keys,*profile.animation_frames,
                    profile.animation_reference)):
            raise ImageryError("Invalid private staging identifiers.")
        for value in (profile.review_directory,profile.review_file):
            p=Path(value)
            if p.is_absolute() or ".." in p.parts or not value:
                raise ImageryError("Use review paths relative to the supplied source directory.")
        if (len(profile.mosaic_review_keys)!=3 or len(set(profile.mosaic_review_keys))!=3
                or len(profile.archive_tiles)!=2 or len(profile.animation_frames)<2
                or profile.animation_reference not in profile.animation_frames):
            raise ImageryError("Private profile must identify two archive tiles, three distinct review keys and a valid animation reference.")
        return profile


def _base(padpulse,profile):
    base=(padpulse/profile.review_directory).resolve()
    report=(base/profile.review_file).resolve()
    if not base.is_relative_to(padpulse.resolve()) or not report.is_relative_to(base):
        raise ImageryError("Private review paths escape the supplied directory.")
    return base,report



def sha(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _write_tiff(path, image, mask, transform_, crs, tags=None):
    h, w = image.shape[1:]
    profile = dict(driver="GTiff", width=w, height=h, count=image.shape[0], dtype=image.dtype,
                   transform=transform_, crs=crs, tiled=True, blockxsize=256, blockysize=256,
                   compress="deflate", zlevel=3)
    with atomic_tiff(path, profile) as dst:
        dst.write(image)
        dst.write_mask(mask.astype("uint8") * 255)
        if tags:
            dst.update_tags(**tags)


def _asset(root, id, path, label, **extra):
    with rasterio.open(path) as r:
        return dict(id=id, path=str(path.relative_to(root)), label=label, width=r.width, height=r.height,
                    bands=r.count, dtype=r.dtypes[0], crs=str(r.crs) if r.crs else None,
                    bounds=list(r.bounds), pixel_size=list(r.res),
                    sha256=sha(path), **extra)


def _crop(source, destination, window, **tags):
    with rasterio.open(source) as r:
        image = r.read(window=window)
        mask = r.dataset_mask(window=window)>0
        _write_tiff(destination, image, mask, r.window_transform(window), r.crs,
                    {**{k:v for k,v in r.tags().items() if k in ("OUTCOME_ID","ITEM_ID","CAPTURE_UTC","COLLECTION")},
                     **tags})


def _copy_cached(source, destination):
    with source.open("rb") as f, destination.open("xb") as g:
        shutil.copyfileobj(f,g)
    os.chmod(destination,0o600)


def _archive_tiles(output,neoninsta,assets,profile):
    """Independently cached provider products for the offline archive view."""
    src_dir=neoninsta/"runtime/sr_lab/images"
    for alias,key in zip(("archive-west","archive-southeast"),profile.archive_tiles):
        if any(a["id"]==alias for a in assets):continue
        src=src_dir/(key+".tif")
        meta=json.loads((src_dir/(key+".json")).read_text())
        with rasterio.open(src) as r:
            tags=r.tags()
            if meta.get("method")!="original" or tags.get("OUTCOME_ID")!=profile.outcome:
                raise ImageryError("Archive cache item mismatch.")
        target=output/"demo"/(alias+".tif")
        if not target.exists():_copy_cached(src,target)
        assets.append(_asset(output,alias,target,f"NewSat cached product · {tags['CAPTURE_UTC'][:10]}",
            group="archive",source="NewSat",capture=tags["CAPTURE_UTC"],outcome=profile.outcome,
            item_id=tags["ITEM_ID"],provenance="NeonInsta authenticated archive cache",
            product_gsd=.49,complete=True))


def _mosaic_metadata(padpulse, output, assets, profile):
    """Confirm saved COG source provenance against the local archive index.

    Never promote an unverified overview, limited chip, or another collection.
    The catalogue's strip-wide cloud percentage is distinct from local QA.
    """
    from shapely.geometry import box, shape
    from rasterio.warp import transform_bounds
    from ..analytics.cloud import assess_rgb

    base, report_path=_base(padpulse,profile)
    report=json.loads(report_path.read_text())
    mixed={r["key"]:r for r in json.loads((base/"mixed.json").read_text())}
    by_key={a["reviewed_key"]:a for a in assets if a.get("group")=="pad"}
    db=(padpulse/"data/viewer/viewer.sqlite").resolve()
    samples=[]
    with closing(sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)) as conn:
        for key in profile.mosaic_review_keys:
            row=mixed[key]; a=by_key[key]; meta=report["reviewed"]["tiles"][key]
            gsd=meta.get("product")
            if (row["source"]!="newsat" or a["source"]!="NewSat" or not a["complete"]
                or meta.get("method")!="quickview-visual-cog" or meta.get("limited") is not False
                or not isinstance(gsd,(int,float)) or not 0<gsd<=.8
                or a["product_gsd"]!=gsd or a["capture"]!=row["time"]
                or not 0<a["ground_sampling_m"]<=.8):
                raise ImageryError("Mosaic source is not a full-resolution Quickview-visual chip at ≤0.8 m.")
            raw=base/"tiles"/(key+".png")
            if sha(raw)!=meta["sha256"] or sha(output/a["path"])!=a["sha256"]:
                raise ImageryError("Mosaic source fingerprint mismatch.")
            rgba=read_png_rgba(raw)
            if rgba.shape[:2] != (meta["size"],meta["size"]):
                raise ImageryError("Unexpected mosaic chip dimensions.")
            with rasterio.open(output/a["path"]) as src:
                if not (np.array_equal(src.read(),rgba[:,:,:3].transpose(2,0,1))
                        and np.array_equal(src.dataset_mask()>0,rgba[:,:,3]>=128)
                        and (src.dataset_mask()==255).all()):
                    raise ImageryError("Staged mosaic pixels differ from the verified source or have missing coverage.")
                footprint=box(*transform_bounds(src.crs,"EPSG:4326",*src.bounds))
            qa=assess_rgb(rgba[:,:,:3],rgba[:,:,3]>=128,min_valid=100,max_cloud=0,max_center=0)
            if qa["status"]!="clear" or qa["cloud"]!=0 or qa["valid"]!=100:
                raise ImageryError("Mosaic source failed strict local cloud/coverage screening.")
            hits=conn.execute("SELECT DISTINCT outcome_id,cloud FROM pad_site_outcomes WHERE site_id=? AND captured_at=?",
                              (profile.pad_site,row["time"])).fetchall()
            if len(hits)!=1 or hits[0][1] is None or not 0<=hits[0][1]<=.1:
                raise ImageryError("Missing or unclear near-zero-cloud archive outcome metadata.")
            outcome,strip_cloud=hits[0]
            products=conn.execute("""SELECT DISTINCT p.item,g.product,p.footprint
                FROM newsat_l1b_products p JOIN visual_gsd g
                ON g.scope=p.scope AND g.outcome=p.outcome AND g.item=p.item
                WHERE p.outcome=? AND p.item LIKE '%QUICKVIEW_VISUAL%'""",(outcome,))
            matches={(item,product) for item,product,geom in products
                     if shape(json.loads(geom)).covers(footprint)}
            if len(matches)!=1 or next(iter(matches))[1]!=gsd:
                raise ImageryError("Could not verify the exact covering Quickview-visual product and GSD.")
            item,_=next(iter(matches))
            samples.append(dict(asset=a,collection="quickview-visual",outcome=outcome,item_id=item,
                outcome_cloud_percent=strip_cloud,source_chip_cloud_percent=qa["cloud"],
                cloud_screen=qa["version"],source_chip_sha256=meta["sha256"]))
    if len({s["outcome"] for s in samples})!=3 or len({s["asset"]["capture"][:10] for s in samples})!=3:
        raise ImageryError("Choose three distinct acquisition dates and outcomes.")
    return samples


def _mosaic_windows(width,height):
    """Three different footprints with pairwise overlap and full union coverage."""
    if min(width,height)<20:raise ImageryError("Unexpected mosaic reference dimensions.")
    left=round(width*.55); right=round(width*.4)
    top=round(height*.6); bottom=round(height*.4)
    return (Window(0,0,left,height),Window(right,0,width-right,top),
            Window(right,bottom,width-right,height-bottom))


def _multidate_mosaic(output,assets,padpulse,profile):
    """Clear, independently captured Quickview-visual windows, common grid.

    Original sources cover one 500 m AOI. Cropping gives different overlapping
    footprints. Use the coarsest source grid to avoid inventing resolution.
    Residual image-plane and radiometric differences are intentionally retained.
    """
    from ..imagery.grid import read_grid
    from ..analytics.cloud import assess_rgb
    samples=_mosaic_metadata(padpulse,output,assets,profile)
    reference=max(samples,key=lambda s:s["asset"]["ground_sampling_m"])["asset"]
    result=[]
    with rasterio.open(output/reference["path"]) as ref:
        for letter,sample,win in zip("abc",samples,_mosaic_windows(ref.width,ref.height)):
            key=f"mosaic-clear-{letter}"; result.append(key)
            a=sample["asset"]; provenance={k:v for k,v in sample.items() if k!="asset"}
            with rasterio.open(output/a["path"]) as src:
                pixels,valid=read_grid(src,ref)
            x,y,w,h=map(int,(win.col_off,win.row_off,win.width,win.height))
            pix=np.rint(np.nan_to_num(pixels[:,y:y+h,x:x+w])).clip(0,255).astype("uint8")
            mask=valid[y:y+h,x:x+w]
            qa=assess_rgb(pix.transpose(1,2,0),mask,min_valid=100,max_cloud=0,max_center=0)
            if not mask.all() or qa["status"]!="clear" or qa["cloud"]!=0:
                raise ImageryError("Mosaic window failed strict local cloud/coverage screening.")
            target=output/"demo"/(key+".tif")
            _write_tiff(target,pix,mask,ref.window_transform(win),ref.crs,
                dict(PROCESSOR="mosaic_demo_grid_harmonized",SOURCE_PAD_FRAME=a["id"],
                     CAPTURE_UTC=a["capture"],SOURCE_PRODUCT_GSD=str(a["product_gsd"]),
                     COLLECTION="quickview-visual",OUTCOME_ID=sample["outcome"],ITEM_ID=sample["item_id"],
                     OUTCOME_CLOUD_PERCENT=str(sample["outcome_cloud_percent"]),LOCAL_CLOUD_PERCENT="0",
                     SOURCE_CHIP_SHA256=sample["source_chip_sha256"],CLOUD_SCREEN=qa["version"]))
            assets.append(_asset(output,key,target,f"Window {letter.upper()} · {a['capture'][:10]}",
                source="NewSat",capture=a["capture"],source_asset=a["id"],group="mosaic",
                product_gsd=a["product_gsd"],ground_sampling_m=reference["ground_sampling_m"],
                cloud_percent=qa["cloud"],valid_percent=qa["valid"],complete=True,**provenance,
                provenance="Verified archive-derived Quickview-visual RGB COG chip, reprojected to coarsest source grid and cropped; no residual registration or tonal adjustment."))
    return result


def refresh_mosaic(padpulse: Path, output: Path, profile: StageProfile):
    """Upgrade a staged lab without deleting prior assets or result records."""
    from .store import write_json
    output=output.resolve(); manifest_path=output/"manifest.json"
    manifest=json.loads(manifest_path.read_text())
    if manifest.get("version")==STAGE_VERSION and manifest["demos"]["mosaic_temporal"]==[f"mosaic-clear-{c}" for c in "abc"]:
        return dict(mosaic=manifest["demos"]["mosaic_temporal"],already_current=True)
    if manifest.get("version")!=3:
        raise ImageryError("Refresh requires an existing version 3 staged lab.")
    assets=manifest["assets"]
    ids=_multidate_mosaic(output,assets,padpulse.resolve(),profile)
    manifest["demos"]["mosaic_temporal"]=ids
    manifest["version"]=STAGE_VERSION
    write_json(manifest_path,manifest)
    return dict(mosaic=ids,already_current=False)


def stage(padpulse: Path, neoninsta: Path, output: Path, *, profile: StageProfile, weights=True):
    output=output.expanduser().resolve()
    output.mkdir(parents=True,exist_ok=True,mode=0o700)
    if (output/"manifest.json").exists():
        raise ImageryError("Demo manifest already exists. Use a new runtime directory to restage.")
    padpulse,neoninsta=padpulse.resolve(),neoninsta.resolve()
    base, report_path=_base(padpulse,profile)
    report=json.loads(report_path.read_text())
    mixed=json.loads((base/"mixed.json").read_text())
    if [r["key"] for r in mixed] != report["reviewed"]["keys"]:
        raise ImageryError("PadPulse review and frame sequence do not match.")
    with (padpulse/"data/PadPulse-archive.csv").open() as f:
        site=next(r for r in csv.DictReader(f) if r["site_id"] == profile.pad_site)
    lon,lat=float(site["longitude"]),float(site["latitude"])
    x,y=transform("EPSG:4326","EPSG:3857",[lon],[lat])
    radius=250/cos(radians(lat))
    bounds=[x[0]-radius,y[0]-radius,x[0]+radius,y[0]+radius]
    assets=[]; frames=[]; paths={}
    raw_tiles=report["reviewed"]["tiles"]
    backfill={r["key"]:r for r in report["backfill"]["items"]}
    reviewed_positions={r["key"]:i for i,r in enumerate(mixed)}
    segments=[]
    for r in report["segments"]:
        first,last=reviewed_positions[r["first"]],reviewed_positions[r["last"]]
        segments.append(dict(first=first,last=last,phase=r["phase"],confidence=r["confidence"],
                             description=r["description"],start=r["start"],end=r["end"],source=r["source"],
                             changes=[reviewed_positions[k] for k in r.get("changes",[]) if k in reviewed_positions]))
    stage_dir=output/"demo"
    stage_dir.mkdir(mode=0o700,exist_ok=False)
    try:
        pad_dir=stage_dir/"pad"; pad_dir.mkdir(mode=0o700)
        for i,row in enumerate(mixed):
            key=row["key"]
            if not re.fullmatch(r"[a-f0-9]{24}",key):
                raise ImageryError("Invalid pad frame identifier.")
            meta=raw_tiles.get(key)
            complete=meta is not None
            raw=base/("tiles" if complete else "model-frames")/(key+".png")
            if complete and sha(raw)!=meta["sha256"]:
                raise ImageryError("PadPulse source image hash did not match review.")
            rgba=read_png_rgba(raw)
            h,w=rgba.shape[:2]
            if complete and (h,w)!=(meta["size"],meta["size"]):
                raise ImageryError("Pad tile dimensions disagree with saved review.")
            source="NewSat" if row["source"]=="newsat" else "Sentinel-2"
            target=pad_dir/f"frame-{i+1:03d}.tif"; id=f"pad-{i+1:03d}"
            # Existing complete tiles are all the exact 500 m square, north-up
            # in PadPulse's Web Mercator representation. Incomplete views
            # remain display-only, never silently promoted to analytic chips.
            mask=rgba[:,:,3]>=128
            tif_transform=from_bounds(*bounds,w,h)
            _write_tiff(target,rgba[:,:,:3].transpose(2,0,1),mask,tif_transform,"EPSG:3857",
                        dict(SOURCE=source,CAPTURE_UTC=row["time"],PAD_SITE=profile.pad_site,
                             COMPLETE_COVERAGE=str(complete),ORIGIN="PadPulse archived visual chip"))
            paths[key]=target
            gs=meta.get("native") if complete else None
            product=meta.get("product") if complete else None
            phase=next((s for s in segments if s["first"]<=i<=s["last"]),None)
            bg=backfill.get(key,{})
            quality=bg.get("quality",{}) if source=="Sentinel-2" else {}
            assets.append(_asset(output,id,target,f"{row['time'][:10]} · {source}",
                source=source,capture=row["time"],provenance="User-selected saved archive review",
                complete=complete, native_gsd=gs, product_gsd=product,ground_sampling_m=500/w,group="pad",
                reviewed_key=key))
            frames.append(dict(asset=id,source=source,time=row["time"],complete=complete,
                               native_gsd=gs,product_gsd=product,spacing=500/w,
                               phase=phase["phase"] if phase else "Uncertain",
                               confidence=phase["confidence"] if phase else "low",
                               quality=quality.get("status","reviewed-clear" if source=="NewSat" and complete else "unknown"),
                               evidence=phase["description"] if phase else "No saved observation label."))
        c=report.get("clearing") or {}
        clearing={k:reviewed_positions[v] for k,v in c.items() if k in ("first","lastPre","confirmed") and v in reviewed_positions}
        clearing.update({k:c[k] for k in ("box","confidence","description") if k in c})
        # Staged archive tile: real full-detail product, enough texture for
        # SR, image QA, contact sheets, and an overlapping crop mosaic.
        src_dir=neoninsta/"runtime/sr_lab/images"
        source=src_dir/(profile.source_tile+".tif")
        source_meta=json.loads((src_dir/(profile.source_tile+".json")).read_text())
        if source_meta.get("method")!="original" or source_meta.get("outcome")!=profile.outcome:
            raise ImageryError("Unexpected source archive product.")
        with rasterio.open(source) as r:
            source_tags=r.tags(); original_id=source_tags.get("ITEM_ID")
            if r.crs is None or r.count<3 or min(r.shape)<3000 or source_tags.get("OUTCOME_ID")!=profile.outcome:
                raise ImageryError("Source tile did not match the cached acquisition.")
        original=stage_dir/"archive-original.tif"
        _copy_cached(source,original)
        assets.append(_asset(output,"archive-original",original,"NewSat detail product · "+source_tags["CAPTURE_UTC"][:10],
                             source="NewSat",capture=source_tags["CAPTURE_UTC"],group="archive",
                             outcome=profile.outcome,item_id=original_id,provenance="NeonInsta authenticated archive cache",
                             product_gsd=.49,complete=True))
        _archive_tiles(output,neoninsta,assets,profile)
        # Three deliberately overlapping independent windows from one real
        # capture: consistent photometry, known grid, reproducible seams.
        # They are not represented as three independently captured scenes.
        for label,win in [("a",Window(480,680,1200,1200)),("b",Window(1280,680,1200,1200)),
                          ("c",Window(880,1480,1200,1200))]:
            path=stage_dir/f"mosaic-{label}.tif"
            _crop(original,path,win,DEMO="overlapping source window")
            assets.append(_asset(output,f"mosaic-{label}",path,f"Overlap window {label.upper()}",
                                 source="NewSat",capture=source_tags["CAPTURE_UTC"],group="mosaic",
                                 outcome=profile.outcome,item_id=original_id,provenance="Overlapping crop from one real NewSat product",
                                 product_gsd=.49,complete=True))
        sr=stage_dir/"sr-chip.tif"
        # Fast, visually rich, 512² native pixel exercise.
        _crop(original,sr,Window(1720,780,512,512),DEMO="super resolution source chip")
        assets.append(_asset(output,"sr-chip",sr,"512 px NewSat detail chip",source="NewSat",
                             capture=source_tags["CAPTURE_UTC"],group="sr",outcome=profile.outcome,item_id=original_id,
                             provenance="Crop of cached real NewSat product",product_gsd=.49,complete=True))
        # Controlled experiment, distinct from real date-to-date change:
        # inject known misalignment into exactly the same real raster pixels.
        ref=stage_dir/"reg-reference.tif"
        _crop(original,ref,Window(1300,760,768,768),DEMO="controlled registration reference")
        assets.append(_asset(output,"reg-reference",ref,"Reference · observed imagery",source="NewSat",
                             group="registration",outcome=profile.outcome,item_id=original_id,
                             provenance="Crop of cached real NewSat product",complete=True,product_gsd=.49))
        with rasterio.open(ref) as r:
            rgb=r.read(); mask=r.dataset_mask()>0
            dx,dy=7.25,-5.5
            shifted=np.stack([shift(b.astype("float32"),(dy,dx),order=1,mode="constant",cval=0) for b in rgb])
            sm=shift(mask.astype("uint8"),(dy,dx),order=0,mode="constant",cval=0)>0
            moving=stage_dir/"reg-moving.tif"
            _write_tiff(moving,np.rint(shifted).clip(0,255).astype("uint8"),sm,r.transform,r.crs,
                        dict(DEMO="known injected translation",INJECTED_DX=str(dx),INJECTED_DY=str(dy)))
            assets.append(_asset(output,"reg-moving",moving,"Moving · injected 7.25 px east, 5.5 px north",
                                 source="Derived",group="registration",provenance="Known simulated shift of real reference",
                                 complete=True,product_gsd=.49))
            # A slight rotation/scale/shear for the affine exercise, evaluated
            # in registration pixels, not actual map coordinates.
            matrix=np.array([[1.004,.012],[-.015,.996]])
            center=np.array([r.height/2,r.width/2])
            offset=center-matrix@center + np.array([3.,-5.])
            warped=np.stack([affine_transform(b.astype("float32"),matrix,offset,order=1,
                                               mode="constant",cval=0) for b in rgb])
            wm=affine_transform(mask.astype("uint8"),matrix,offset,order=0,mode="constant",cval=0)>0
            aff=stage_dir/"reg-affine.tif"
            _write_tiff(aff,np.rint(warped).clip(0,255).astype("uint8"),wm,r.transform,r.crs,
                        dict(DEMO="known injected affine transform"))
            assets.append(_asset(output,"reg-affine",aff,"Moving · injected affine distortion",source="Derived",
                                 group="registration",provenance="Known simulated affine distortion of real reference",
                                 complete=True,product_gsd=.49))
        mosaic_temporal=_multidate_mosaic(output,assets,padpulse,profile)
        ref_id=frames[clearing["lastPre"]]["asset"]
        after_id=frames[clearing["confirmed"]]["asset"]
        change_scan=[f["asset"] for f in frames[max(0,clearing["lastPre"]-7):min(len(frames),clearing["confirmed"]+9)]
                     if f["complete"] and f["source"]=="NewSat" and f["asset"]!=ref_id]
        comp=[f["asset"] for f in frames if f["complete"] and f["source"]=="NewSat" and
              f["time"]<=frames[clearing["lastPre"]]["time"]][-5:]
        if weights:
            from ..analytics.sr.models import CHECKPOINTS, verified
            weight_dir=output.parent/"cache/weights"
            weight_dir.mkdir(parents=True,exist_ok=True,mode=0o700)
            for checkpoint in CHECKPOINTS.values():
                old=neoninsta/"runtime/sr_lab/weights"/checkpoint.file
                dest=weight_dir/checkpoint.file
                if old.is_file() and not dest.exists() and verified(old,checkpoint):
                    _copy_cached(old,dest)
        manifest=dict(version=STAGE_VERSION,assets=assets,pad=dict(site=profile.pad_site,region=site["basin"],
            ground_extent_m=500,lon=lon,lat=lat,frames=frames,segments=segments,clearing=clearing,
            reviewed_source="Imported PadPulse Luna review; visual hypotheses, not verified field events.",
            complete_frames=sum(f["complete"] for f in frames)),
            demos=dict(sr="sr-chip",mosaic=["mosaic-a","mosaic-b","mosaic-c"],mosaic_temporal=mosaic_temporal,
                registration=dict(reference="reg-reference",moving="reg-moving",affine="reg-affine",
                                  injected_shift=[7.25,-5.5],temporal=[ref_id,after_id]),
                composite=comp,pad_change=[ref_id,*change_scan],archive="archive-original",
                animation=list(profile.animation_frames),animation_settings=dict(reference=profile.animation_reference,roi=[0,0,1,.35])))
        tmp=output/"manifest.json.tmp"
        tmp.write_text(json.dumps(manifest,indent=2,allow_nan=False));os.chmod(tmp,0o600)
        tmp.rename(output/"manifest.json")
        return dict(assets=len(assets),frames=len(frames),complete=manifest["pad"]["complete_frames"],
                    mosaic=6,review_segments=len(segments))
    except Exception:
        shutil.rmtree(stage_dir,ignore_errors=True)
        raise


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--profile",type=Path,required=True,help="Private cache mapping; never commit this file")
    p.add_argument("--padpulse",type=Path,required=True)
    p.add_argument("--neoninsta",type=Path)
    p.add_argument("--refresh-mosaic",action="store_true",help="Upgrade the clear multi-date mosaic in a version 3 runtime")
    p.add_argument("--output",type=Path,default=Path("runtime/lab"))
    p.add_argument("--no-weights",action="store_true")
    a=p.parse_args(argv)
    profile=StageProfile.read(a.profile)
    if a.refresh_mosaic:
        result=refresh_mosaic(a.padpulse,a.output,profile)
    else:
        if a.neoninsta is None:p.error("--neoninsta is required for fresh staging")
        result=stage(a.padpulse,a.neoninsta,a.output,weights=not a.no_weights,profile=profile)
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    main()
