"""Private lab storage: manifest IDs, atomic result records and preview cache."""
from hashlib import file_digest
from pathlib import Path
import json
import os
import re
import shutil
import tempfile
import threading
from ..errors import ImageryError

_ID=re.compile(r"[A-Za-z0-9_-]{1,120}\Z")
_MAX_ASSETS=2500
_STORAGE_LIMIT=8*1024**3
_SHA=re.compile(r"[a-f0-9]{64}\Z")


def digest(path):
    with Path(path).open("rb") as handle:
        return file_digest(handle,"sha256").hexdigest()


def write_json(path,value):
    path=Path(path)
    tmp=None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent,mode="w",encoding="utf-8",delete=False) as f:
            tmp=Path(f.name);json.dump(value,f,allow_nan=False,indent=2)
        os.replace(tmp,path)
    finally:
        if tmp is not None:tmp.unlink(missing_ok=True)


def valid_id(id):
    if not isinstance(id,str) or not _ID.fullmatch(id):
        raise ImageryError("Unknown asset identifier.")
    return id


class LabStore:
    def __init__(self,root):
        self.root=Path(root).expanduser().resolve()
        self.root.mkdir(parents=True,exist_ok=True,mode=0o700)
        self.results=self.root/"results";self.previews=self.root/"previews";self.imports=self.root/"imports"
        for folder in (self.results,self.previews,self.imports):
            if folder.is_symlink():raise ImageryError("Lab storage directory must not be a symlink.")
            folder.mkdir(exist_ok=True,mode=0o700)
        self.lock=threading.RLock()
        self.assets={}
        self.cache={}
        self.manifest={}
        self.examples={}
        p=self.root/"manifest.json"
        if p.is_file():
            if p.is_symlink():raise ImageryError("Lab manifest may not be a symlink.")
            if p.stat().st_size>4*1024**2:raise ImageryError("Lab manifest exceeds size limit.")
            d=json.loads(p.read_text())
            self.manifest={k:d[k] for k in ("version","pad","demos") if k in d}
            for a in d.get("assets",[]):self._register(a)
        # Restore completed records; paths always remain inside the runtime root.
        for folder in sorted(self.results.iterdir(),key=lambda p:p.stat().st_mtime,reverse=True)[:300]:
            self._load_record(folder)
        for folder in sorted(self.imports.iterdir(),key=lambda p:p.stat().st_mtime,reverse=True)[:250]:
            self._load_record(folder,cache=False)
        # The optional local verification report provides instant previews,
        # never executable state. Only expose completed outputs still registered.
        p=self.root/"verification.json"
        if p.is_file() and not p.is_symlink() and p.stat().st_size<=2*1024**2:
            try:
                verification=json.loads(p.read_text())
                for name,job in verification.items():
                    if job.get("status")!="complete" or not job.get("preset"):continue
                    result=job["result"]
                    if any(a["id"] not in self.assets for a in result.get("assets",[])):continue
                    if any(i not in self.assets for i in job["preset"]["inputs"]):continue
                    self.examples[name]={"preset":job["preset"],"result":result,"elapsed_seconds":job.get("compute_seconds",job.get("elapsed_seconds"))}
            except (ValueError,TypeError,KeyError,AttributeError):
                self.examples={}


    def path(self,record):
        rel=record.get("path")
        if not isinstance(rel,str) or Path(rel).is_absolute():
            raise ImageryError("Invalid stored asset location.")
        p=(self.root/rel)
        resolved=p.resolve()
        if (not resolved.is_relative_to(self.root) or resolved!=p or p.is_symlink() or not resolved.is_file()):
            raise ImageryError("Stored asset is missing or outside lab storage.")
        return resolved

    def _register(self,a):
        id=valid_id(a["id"])
        if not isinstance(a.get("sha256"),str) or not _SHA.fullmatch(a["sha256"]):
            raise ImageryError("Invalid stored asset fingerprint.")
        self.path(a)
        with self.lock:
            if id in self.assets and self.assets[id]!=a:raise ImageryError("Conflicting stored asset identity.")
            if len(self.assets)>=_MAX_ASSETS and id not in self.assets:raise ImageryError("Asset library limit reached.")
            self.assets[id]=a

    def _register_many(self,records):
        # Validate the whole result before publishing any asset ID.
        with self.lock:
            pending={}
            for a in records:
                id=valid_id(a["id"])
                self.path(a)
                if not isinstance(a.get("sha256"),str) or not _SHA.fullmatch(a["sha256"]):
                    raise ImageryError("Invalid stored asset fingerprint.")
                if id in pending or (id in self.assets and self.assets[id]!=a):
                    raise ImageryError("Conflicting stored asset identity.")
                pending[id]=a
            if len(self.assets.keys()|pending.keys())>_MAX_ASSETS:
                raise ImageryError("Asset library limit reached.")
            self.assets.update(pending)

    def _load_record(self,folder,cache=True):
        try:
            if not folder.is_dir() or folder.is_symlink():return
            f=folder/"result.json"
            if not f.is_file() or f.is_symlink() or f.stat().st_size>4*1024**2:return
            record=json.loads(f.read_text())
            self._register_many(record.get("assets",[]))
            key=record.get("cache_key")
            if cache and key:self.cache.setdefault(key,record)
        except (ValueError,OSError,KeyError,TypeError,ImageryError):
            return

    def available_bytes(self):
        # Soft workstation quota; never deletes user inputs to make room.
        used=0
        for parent,dirs,files in os.walk(self.root,followlinks=False):
            # Full strips have a dedicated 32 GiB budget. They cannot consume
            # the 8 GiB allowance for ordinary jobs, chips and imports.
            if Path(parent)==self.root and "l1c" in dirs:dirs.remove("l1c")
            dirs[:]=[d for d in dirs if not (Path(parent)/d).is_symlink()]
            for name in files:
                p=Path(parent)/name
                try:
                    if not p.is_symlink():used+=p.stat().st_size
                except FileNotFoundError:continue
        return max(0,min(_STORAGE_LIMIT-used,shutil.disk_usage(self.root).free-512*1024**2))

    def get(self,id):
        with self.lock:
            a=self.assets.get(valid_id(id))
            if not a:raise ImageryError("Unknown asset identifier.")
            return a

    def file(self,id):
        return self.path(self.get(id))

    def fingerprint(self,id):
        a=self.get(id);path=self.path(a)
        # Content identity, not filename or mtime. Reject modified staged
        # assets rather than reuse stale analytics with incorrect provenance.
        actual=digest(path)
        if actual!=a.get("sha256"):raise ImageryError("A staged input changed. Import it as a new asset.")
        return actual

    @staticmethod
    def public(a):
        return {k:v for k,v in a.items() if k not in ("path","sha256")}

    def public_result(self,r):
        return dict(data=r.get("data",{}),assets=[self.public(a) for a in r.get("assets",[])])

    def state(self):
        with self.lock:
            return {**self.manifest,"assets":[self.public(a) for a in self.assets.values()],"examples":self.examples}

    def add_result(self,folder,assets,data,key=None,compute_seconds=None):
        record=dict(assets=assets,data=data,cache_key=key,compute_seconds=compute_seconds)
        if self.available_bytes()<=0:raise ImageryError("Lab storage quota reached. Remove old private results before adding more.")
        with self.lock:
            if len(self.assets)+len(assets)>_MAX_ASSETS:
                raise ImageryError("Lab asset limit reached.")
            # Persist atomically before publishing; if validation fails the
            # worker removes the unpublished folder.
            write_json(folder/"result.json",record)
            self._register_many(assets)
            if key:self.cache[key]=record
        return record

    def cached(self,key):
        with self.lock:record=self.cache.get(key)
        if not record:return None
        try:
            if any(digest(self.path(a))!=a["sha256"] for a in record["assets"]):return None
        except (OSError,ImageryError):
            return None
        return record

    def raster_asset(self,id,path,label,*,group="result",**extra):
        import rasterio
        from rasterio.warp import transform_bounds
        with rasterio.open(path) as r:
            import numpy as np
            samples=r.width*r.height*sum(np.dtype(d).itemsize for d in r.dtypes)
            if r.driver!="GTiff" or r.count<1 or r.count>16 or r.width*r.height>100_000_000 or samples>512*1024**2:
                raise ImageryError("Unsupported raster dimensions, driver, band count or decoded sample budget.")
            try:wgs84=list(transform_bounds(r.crs,"EPSG:4326",*r.bounds)) if r.crs else None
            except (ValueError,rasterio.errors.RasterioError):wgs84=None
            return dict(id=valid_id(id),path=str(Path(path).relative_to(self.root)),label=label,
                        kind="raster",group=group,width=r.width,height=r.height,bands=r.count,dtype=r.dtypes[0],
                        crs=str(r.crs) if r.crs else None,bounds=list(r.bounds),wgs84_bbox=wgs84,
                        pixel_size=list(r.res),sha256=digest(path),processor=r.tags().get("PROCESSOR"),**extra)

    def artifact(self,id,path,label,kind):
        return dict(id=valid_id(id),path=str(Path(path).relative_to(self.root)),label=label,
                    kind=kind,group="result",sha256=digest(path))

    def preview(self,id,size):
        from ..imagery.visual import preview_rgb
        a=self.get(id)
        if a.get("kind","raster")=="image":return self.path(a)
        if a.get("kind","raster")!="raster":raise ImageryError("This asset has no raster preview.")
        if size not in (160,256,384,512,768,1024,1536):raise ImageryError("Unsupported preview size.")
        name=f"{a['sha256']}-{size}.png"
        target=self.previews/name
        if target.is_file() and not target.is_symlink():return target
        with self.lock:
            if target.is_file() and not target.is_symlink():return target
            image=preview_rgb(self.path(a),size)
            with tempfile.NamedTemporaryFile(dir=self.previews,suffix=".png",delete=False) as f:tmp=Path(f.name)
            try:
                image.save(tmp,format="PNG",compress_level=2);os.replace(tmp,target)
            finally:tmp.unlink(missing_ok=True)
            candidates=sorted((p for p in self.previews.glob("*.png") if not p.is_symlink()),key=lambda p:p.stat().st_mtime,reverse=True)
            total=0
            for p in candidates:
                total+=p.stat().st_size
                if total>256*1024**2 and p!=target:p.unlink(missing_ok=True)
        return target
