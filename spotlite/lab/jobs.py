"""Small, bounded local job queue and reproducible artifact cache."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict,is_dataclass
from hashlib import sha256
import json
from pathlib import Path
import shutil
import threading
import time
import uuid
from ..errors import SpotliteError,ImageryError

VERSION="lab-5"
LOCAL={"sr","registration","mosaic","composite","quality","cloud_series","contact_sheet",
       "animation","registered_animation","temporal_change","false_color","index","cog","chip","pansharpen","difference"}
REMOTE={"archive_search","archive_outcome","archive_download","archive_chip","archive_series","wellpad"}
ALL=LOCAL|REMOTE
_LIMITS={"sr":(1,1),"registration":(2,2),"mosaic":(1,8),"composite":(2,16),"quality":(1,1),
         "cloud_series":(1,150),"temporal_change":(2,61),"contact_sheet":(1,150),"animation":(2,60),"registered_animation":(2,60),"false_color":(1,1),
         "index":(1,1),"cog":(1,1),"chip":(1,1),"pansharpen":(2,2),"difference":(2,2),
         "wellpad":(1,60),"archive_search":(0,0),"archive_outcome":(0,0),
         "archive_download":(0,0),"archive_chip":(0,0),"archive_series":(0,0)}
_ALLOWED={
 "sr":{"method","scale","mode","region","download_weights"},
 "registration":{"method","max_shift","threshold","min_pixels"},
 "mosaic":{"method"},"composite":{"min_observations","screen_clouds"},"quality":{"max_band_shift"},
 "cloud_series":set(),"temporal_change":{"roi","threshold","max_shift","min_pixels"},"contact_sheet":{"columns","tile_size"},"animation":{"seconds","size"},
 "registered_animation":{"seconds","size","method","reference_index","roi","max_shift","match_tones"},
 "false_color":{"bands","lower","upper"},"index":{"positive_band","negative_band","name"},
 "cog":set(),"chip":{"window"},"pansharpen":{"bands","pan_band"},"difference":{"band"},
 "wellpad":{"allow_external"},"archive_search":{"start","end","bbox","collection","max_cloud","max_gsd","min_sun_elevation"},
 "archive_outcome":{"outcome","collection"},"archive_download":{"outcome","items","collection"},
 "archive_chip":{"outcome","item","collection","max_side","bounds","window"},
 "archive_series":{"start","end","max_frames","max_cloud","max_gsd"}
}


def _jsonable(value):
    if is_dataclass(value):value=asdict(value)
    if isinstance(value,Path):return value.name
    if isinstance(value,dict):return {k:_jsonable(v) for k,v in value.items()}
    if isinstance(value,(list,tuple)):return [_jsonable(v) for v in value]
    return value


def _bounded(val,lo,hi,*,integer=False):
    import math
    if (type(val) is not int if integer else type(val) not in (int,float)) or not math.isfinite(val) or not lo<=val<=hi:
        raise ImageryError("Parameter outside supported range.")
    return val


def _boolean(value):
    if type(value) is not bool:raise ImageryError("Expected a boolean option.")
    return value


def _choice(value,choices):
    if value not in choices:raise ImageryError("Unsupported processing option.")
    return value


def _array(value,n,*,integer=False,lo=-1e12,hi=1e12):
    if not isinstance(value,list) or len(value)!=n:raise ImageryError("Invalid parameter sequence.")
    return [_bounded(x,lo,hi,integer=integer) for x in value]


class JobManager:
    def __init__(self,store,settings=None):
        self.store=store;self.settings=settings
        self.jobs={};self.lock=threading.RLock()
        self.pool=ThreadPoolExecutor(max_workers=1,thread_name_prefix="spotlite-lab")

    def close(self):
        self.pool.shutdown(wait=True,cancel_futures=True)

    def get(self,id):
        with self.lock:
            if id not in self.jobs:raise ImageryError("Job not found.")
            return dict(self.jobs[id])

    def _update(self,id,**values):
        with self.lock:self.jobs[id].update(values)

    def submit(self,kind,inputs,options):
        if kind not in ALL or not isinstance(inputs,list) or not isinstance(options,dict):
            raise ImageryError("Unsupported lab job.")
        lo,hi=_LIMITS[kind]
        if not lo<=len(inputs)<=hi or len(set(inputs))!=len(inputs) or set(options)-_ALLOWED[kind]:
            raise ImageryError("Invalid job inputs or options.")
        for id in inputs:
            a=self.store.get(id)
            if a.get("kind","raster")!="raster":raise ImageryError("Select raster inputs.")
        if kind=="wellpad" and options.get("allow_external") is not True:
            raise ImageryError("Confirm permission to transmit selected chips to OpenAI.")
        with self.lock:
            if sum(j["status"] in ("queued","running") for j in self.jobs.values())>=4:
                raise ImageryError("The local worker queue is full. Wait for another job.")
            # Completed jobs are also persisted in the result folders.
            while len(self.jobs)>=200:
                oldest=next((id for id,j in self.jobs.items() if j["status"] not in ("queued","running")),None)
                if not oldest:break
                del self.jobs[oldest]
            id=uuid.uuid4().hex
            self.jobs[id]=dict(id=id,kind=kind,status="queued",progress="Waiting for worker",created=time.time())
            self.pool.submit(self._run,id,kind,inputs,options)
            return dict(self.jobs[id])

    def _run(self,id,kind,inputs,options):
        start=time.monotonic()
        folder=None
        self._update(id,status="running",progress="Checking input identities")
        try:
            recs=[self.store.get(a) for a in inputs]
            paths=[self.store.path(a) for a in recs]
            fingerprints=[self.store.fingerprint(a) for a in inputs]
            key=None
            if kind in LOCAL:
                key=sha256(json.dumps([VERSION+"-animation-2" if kind=="registered_animation" else VERSION,kind,inputs,fingerprints,options],sort_keys=True,allow_nan=False).encode()).hexdigest()
                cached=self.store.cached(key)
                if cached is not None:
                    self._update(id,status="complete",progress="Reused verified cached result",cached=True,
                                 elapsed_seconds=round(time.monotonic()-start,3),compute_seconds=cached.get("compute_seconds"),result=self.store.public_result(cached))
                    return
            if self.store.available_bytes()<64*1024**2:
                raise ImageryError("Lab storage quota or free disk space limit reached.")
            folder=self.store.results/id
            folder.mkdir(mode=0o700)
            def progress(s):self._update(id,progress=str(s)[:180])
            assets,data=self._execute(kind,recs,paths,options,folder,id,progress)
            compute=round(time.monotonic()-start,3)
            result=self.store.add_result(folder,assets,_jsonable(data),key,compute_seconds=compute)
            self._update(id,status="complete",progress="Complete",cached=False,
                         elapsed_seconds=round(time.monotonic()-start,3),compute_seconds=compute,result=self.store.public_result(result))
        except Exception as exc:
            if folder is not None:shutil.rmtree(folder,ignore_errors=True)
            # SDK exceptions are deliberately safe at the boundary. Do not
            # expose raw rasterio/HTTP exceptions, file paths or provider URLs.
            msg=str(exc)[:400] if isinstance(exc,SpotliteError) else "Processing failed. Check compatible inputs and parameters."
            self._update(id,status="failed",progress="Failed",error=msg,elapsed_seconds=round(time.monotonic()-start,3))

    def _execute(self,kind,recs,paths,opt,folder,id,progress):
        from ..analytics import registry
        from ..imagery.visual import preview_rgb
        assets=[];data={}
        def raster(name,label,**kw):
            path=folder/(name+".tif")
            assets.append(self.store.raster_asset(f"r-{id}-{name}",path,label,**kw))
            return assets[-1]["id"]
        def output(name):return folder/(name+".tif")
        def artifact(name,label,kind):
            path=folder/name
            assets.append(self.store.artifact(f"r-{id}-{path.stem}-{kind}",path,label,kind))
            return assets[-1]["id"]
        def value(k,default):return opt.get(k,default)
        labels=[a["label"] for a in recs]
        progress("Running "+kind.replace("_"," "))
        if kind=="sr":
            from ..analytics.sr import SuperResolution
            method=_choice(value("method","lanczos"),("lanczos","swinir","realesrgan"))
            scale=_choice(value("scale",2),(2,4))
            region=value("region",None)
            if region is not None:region=_array(region,4,integer=True,lo=0,hi=100000)
            w,h=region[2:] if region else (recs[0]["width"],recs[0]["height"])
            if w*h*scale**2>64_000_000 or w*h*scale**2*5>self.store.available_bytes():
                raise ImageryError("Select a smaller source window; lab SR output is limited to 64 megapixels and available disk.")
            weights_dir=(self.settings.cache_dir if self.settings else self.store.root.parent/"cache")/"weights"
            SuperResolution().run(paths[0],output("enhanced"),method=method,scale=scale,region=region,
                mode=_choice(value("mode","fast"),("fast","original")),allow_download=_boolean(value("download_weights",False)),
                weights_dir=weights_dir,progress=progress)
            result_id=raster("enhanced",f"{method} · {scale}× sampling",provenance="Local SR; visual detail is not validated optical resolution.")
            import rasterio
            with rasterio.open(output("enhanced")) as r:
                tags=r.tags()
                original=recs[0]["id"]
                if region is not None:
                    from ..imagery.transforms import pixel_chip
                    pixel_chip(paths[0],output("source-window"),window=region)
                    original=raster("source-window","Original selected source window")
                data=dict(original=original,enhanced=result_id,method=method,scale=scale,device=tags.get("DEVICE"),
                          precision=tags.get("PRECISION"),source_window=tags.get("SOURCE_WINDOW"),pixel_size=list(r.res))
        elif kind=="registration":
            import numpy as np
            import rasterio
            from ..imagery.grid import regrid
            from ..analytics.registration import coregister,coregister_affine
            method=_choice(value("method","translation"),("translation","affine"))
            max_shift=_bounded(value("max_shift",24),2,80,integer=True)
            progress("Geospatial reprojection")
            regrid(paths[1],paths[0],output("moving-grid"))
            registry.run("difference",paths[0],output("moving-grid"),output("before"))
            progress("Estimating sub-pixel "+method)
            fn=coregister if method=="translation" else coregister_affine
            report=fn(paths[0],paths[1],output("aligned"),max_shift=max_shift)
            progress("Measuring residual difference and vectorizing changes")
            registry.run("difference",paths[0],output("aligned"),output("after"))
            # Compare MAE over the *same* pixels and fix the visual range for
            # both previews to avoid misleading independent stretch.
            with rasterio.open(output("before"),"r+") as b,rasterio.open(output("after"),"r+") as a:
                before=b.read(1,masked=True).filled(np.nan);after=a.read(1,masked=True).filled(np.nan)
                valid=np.isfinite(before)&np.isfinite(after)
                lo=max(1,float(np.percentile(np.abs(before[valid]),98))) if valid.any() else 1
                a.update_tags(DISPLAY_RANGE=lo);b.update_tags(DISPLAY_RANGE=lo)
                mae0=float(np.abs(before[valid]).mean()) if valid.any() else None
                mae1=float(np.abs(after[valid]).mean()) if valid.any() else None
            threshold=_bounded(value("threshold",30),1,255)
            min_pixels=_bounded(value("min_pixels",32),4,10000,integer=True)
            change=registry.run("change_regions",output("after"),output("regions"),folder/"regions.geojson",
                                threshold=threshold,min_pixels=min_pixels)
            data=dict(reference=recs[0]["id"],moving=recs[1]["id"],moving_grid=raster("moving-grid","Unregistered · reference grid"),
                aligned=raster("aligned","Co-registered moving image"),before=raster("before","Before alignment · signed difference"),
                after=raster("after","After alignment · signed difference"),regions=raster("regions","Thresholded residual change"),
                vectors=artifact("regions.geojson","Change polygons (GeoJSON)","geojson"),report=_jsonable(report),
                mean_absolute_before=mae0,mean_absolute_after=mae1,common_pixels=int(valid.sum()),
                change=_jsonable(change),threshold=threshold,method=method)
        elif kind=="mosaic":
            import numpy as np
            import rasterio
            method=_choice(value("method","first"),("first","feather"))
            registry.run("mosaic",paths,output("mosaic"),method=method,support_path=output("support"))
            with rasterio.open(output("support")) as r:
                counts=r.read(1);valid=counts>0
                coverage=float(valid.mean());overlap=float((counts>1).sum()/valid.sum())
            data=dict(output=raster("mosaic","Mask-aware mosaic"),support=raster("support","Source coverage count"),
                inputs=[a["id"] for a in recs],tiles=len(paths),method=method,coverage=coverage,overlap=overlap)
        elif kind=="composite":
            result=registry.run("temporal_median",paths,paths[0],output("median"),output("support"),
                min_observations=_bounded(value("min_observations",2),1,len(paths),integer=True),
                screen_clouds=_boolean(value("screen_clouds",False)))
            data=dict(output=raster("median","Temporal median"),support=raster("support","Observation support count"),report=_jsonable(result))
        elif kind=="quality":
            data=registry.run("quality",paths[0],max_band_shift=_bounded(value("max_band_shift",5),2,12,integer=True))
        elif kind=="cloud_series":
            rows=[]
            for i,(p,a) in enumerate(zip(paths,recs),1):
                progress(f"Screening {i}/{len(paths)} observations")
                rows.append(dict(asset=a["id"],**registry.run("cloud_screen",p)))
            data=dict(rows=rows)
        elif kind=="temporal_change":
            if ({a.get("source") for a in recs} not in ({"NewSat"}, {"Synthetic"})
                    or any(a.get("complete") is not True for a in recs)):
                raise ImageryError("Select complete RGB chips of the same area and source (NewSat or synthetic exercise).")
            progress("Registering time-series chips and screening residual change")
            data=registry.run("temporal_change_scan",paths[0],paths[1:],
                roi=_array(value("roi",[.25,.25,.75,.75]),4,lo=0,hi=1),
                threshold=_bounded(value("threshold",15),1,100),
                max_shift=_bounded(value("max_shift",24),2,80,integer=True),
                min_pixels=_bounded(value("min_pixels",16),4,10000,integer=True))
            data["reference"]=recs[0]["id"]
            for row in data["rows"]:
                a=recs[row["index"]+1]
                row.update(asset=a["id"],capture=a.get("capture"))
        elif kind=="contact_sheet":
            registry.run("contact_sheet",paths,labels,folder/"contact-sheet.png",
                         columns=_bounded(value("columns",5),2,10,integer=True),tile_size=_bounded(value("tile_size",200),80,400,integer=True))
            data=dict(output=artifact("contact-sheet.png","Contact sheet","image"))
        elif kind=="animation":
            registry.run("animation",paths,labels,folder/"time-series.gif",
                         seconds=_bounded(value("seconds",.6),.2,5),size=_bounded(value("size",384),128,512,integer=True))
            data=dict(output=artifact("time-series.gif","Time series animation","image"))
        elif kind=="registered_animation":
            report=registry.run("registered_animation",paths,[a.get("capture") or a["label"] for a in recs],folder,
                method=_choice(value("method","auto"),("none","translation","affine","auto")),
                reference_index=_bounded(value("reference_index",0),0,len(paths)-1,integer=True),
                roi=_array(value("roi",[0.,0.,1.,1.]),4,lo=0,hi=1),
                max_shift=_bounded(value("max_shift",32),2,80,integer=True),
                seconds=_bounded(value("seconds",.65),.2,5),size=_bounded(value("size",512),128,512,integer=True),
                match_tones=_boolean(value("match_tones",False)),progress=progress)
            for row in report["rows"]:row.update(asset=recs[row["index"]]["id"],capture=recs[row["index"]].get("capture"))
            data=dict(report=report,reference=recs[report["reference_index"]]["id"],
                original=artifact("original.gif","Grid-only animation","image"),
                stabilized=artifact("stabilized.gif","Stabilized animation","image"),
                comparison=artifact("comparison.gif","Synchronized before and after","image"))
        elif kind=="false_color":
            registry.run("false_color",paths[0],output("display"),bands=_array(value("bands",[3,2,1]),3,integer=True,lo=1,hi=16),
                lower=_bounded(value("lower",2),0,100),upper=_bounded(value("upper",98),0,100))
            data=dict(output=raster("display","Display band mapping · stretched"))
        elif kind=="index":
            name=_choice(value("name","normalized_difference"),("normalized_difference","NDVI","NDWI"))
            registry.run("normalized_difference",paths[0],output("index"),positive_band=_bounded(value("positive_band",2),1,16,integer=True),
                negative_band=_bounded(value("negative_band",1),1,16,integer=True),name=name)
            data=dict(output=raster("index",name),notice="Quantitative indices require calibrated compatible spectral bands.")
        elif kind=="cog":
            registry.run("cog",paths[0],output("cog"))
            data=dict(output=raster("cog","Cloud Optimized GeoTIFF"))
        elif kind=="chip":
            from ..imagery.transforms import pixel_chip
            win=_array(value("window",[0,0,256,256]),4,integer=True,lo=0,hi=100000)
            pixel_chip(paths[0],output("chip"),window=win)
            data=dict(output=raster("chip","Selected pixel window"))
        elif kind=="pansharpen":
            registry.run("pansharpen",paths[0],paths[1],output("fusion"),bands=_array(value("bands",[1,2,3]),3,integer=True,lo=1,hi=16),
                         pan_band=_bounded(value("pan_band",1),1,16,integer=True))
            data=dict(output=raster("fusion","Brovey display fusion"),notice="Experimental visual fusion, not quantitative spectral reconstruction.")
        elif kind=="difference":
            registry.run("difference",paths[0],paths[1],output("difference"),band=_bounded(value("band",1),1,16,integer=True))
            data=dict(output=raster("difference","Signed difference"))
        elif kind=="wellpad":
            from ..analytics.wellpad import Frame,detect
            frames=[]
            for a,p in zip(recs,paths):
                if a.get("complete") is not True or a.get("source") not in ("NewSat","Sentinel-2") or not a.get("capture"):
                    raise ImageryError("Only complete, dated PadPulse source frames may be reviewed.")
                gs=a.get("native_gsd") or a.get("product_gsd") or a.get("ground_sampling_m")
                frames.append(Frame(p,a["capture"],gs,a["source"],a["id"]))
            data=detect(frames,allow_external=True,settings=self.settings)
        else:
            from .. import SatellogicClient
            collection=_choice(value("collection","quickview-visual"),("quickview-visual","quickview-visual-thumb","l1d-sr"))
            with SatellogicClient(self.settings) as client:
                if kind=="archive_outcome":
                    rows=client.outcome(value("outcome",""),collection=collection,max_pages=30)
                    data=dict(items=[i.metadata() for i in rows])
                elif kind=="archive_search":
                    rows=client.search(start=value("start",""),end=value("end",""),bbox=_array(value("bbox",[]),4,lo=-180,hi=180),
                        collection=collection,max_cloud=opt.get("max_cloud"),max_gsd=opt.get("max_gsd"),
                        min_sun_elevation=opt.get("min_sun_elevation"),max_pages=20)
                    data=dict(items=[i.metadata() for i in rows])
                elif kind=="archive_series":
                    from .harbor import fetch_harbor
                    frames,report=fetch_harbor(client,folder,start=value("start",""),end=value("end",""),
                        max_frames=_bounded(value("max_frames",10),3,16,integer=True),
                        max_cloud=_bounded(value("max_cloud",5),0,20),max_gsd=_bounded(value("max_gsd",.8),.3,1.5),progress=progress)
                    for i,frame in enumerate(frames):
                        path=frame.pop("path")
                        assets.append(self.store.raster_asset(f"r-{id}-harbor-{i}",path,f"{frame['capture'][:10]} · Long Beach Harbor",
                            group="archive",source="NewSat",series="long-beach-harbor",complete=True,
                            provenance="Verified full-cover Quickview-visual COG chip; local RGB cloud screen",**frame))
                    data=dict(inputs=[a["id"] for a in assets],report=report)
                elif kind=="archive_download":
                    ids=value("items",[])
                    if not isinstance(ids,list) or not 1<=len(ids)<=8 or len(set(ids))!=len(ids):
                        raise ImageryError("Select 1–8 exact tiles.")
                    fn=client.download_previews if collection=="quickview-visual-thumb" else client.download_tiles
                    remaining=self.store.available_bytes()
                    if collection=="quickview-visual-thumb":downloaded=fn(value("outcome",""),ids,folder,max_bytes=min(128*1024**2,remaining))
                    else:downloaded=fn(value("outcome",""),ids,folder,collection=collection,max_bytes=min(1024**3,remaining))
                    for i,path in enumerate(downloaded):
                        assets.append(self.store.raster_asset(f"r-{id}-tile-{i}",path,f"Archive tile {i+1}",
                            group="archive",outcome=value("outcome",""),item_id=ids[i],source="NewSat",
                            provenance="Read-only Satellogic archive delivery"))
                    data=dict(downloaded=len(assets))
                else:
                    stats=client.download_chip(value("outcome",""),value("item",""),output("archive-chip"),collection=collection,
                                            max_side=_bounded(value("max_side",1024),64,2048,integer=True),
                                            bounds=opt.get("bounds"),window=opt.get("window"))
                    data=dict(output=raster("archive-chip","Bounded COG overview / chip",group="archive",
                        outcome=value("outcome",""),item_id=value("item",""),source="NewSat"),transfer=_jsonable(stats))
        return assets,data
