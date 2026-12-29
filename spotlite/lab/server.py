"""Loopback-only visual lab. Only reviewed whole-strip L1C orders are exposed."""
from contextlib import asynccontextmanager
from pathlib import Path
import argparse
import os
import re
import shutil
import tempfile
from urllib.parse import unquote
from uuid import uuid4

from ..config import Settings, read_env_file as _env_file
from ..errors import SpotliteError,ImageryError,ConfigurationError
from .store import LabStore
from .jobs import JobManager

MAX_IMPORT=128*1024**2
_STATIC=Path(__file__).resolve().parent/"static"


def create_app(root,settings=None,*,find_l1c_demo=False):
    from fastapi import FastAPI, Request, HTTPException
    from fastapi.responses import FileResponse, JSONResponse
    from fastapi.staticfiles import StaticFiles
    from pydantic import BaseModel,ConfigDict,Field
    from typing import Any
    # FastAPI resolves annotations from globals, including Request.
    globals()["Request"]=Request
    settings=settings or Settings.from_env()
    store=LabStore(root)
    manager=JobManager(store,settings)
    @asynccontextmanager
    async def lifespan(app):
        if find_l1c_demo:
            l1c.start_demo_search()
        yield
        l1c.close()
        manager.close()
    app=FastAPI(title="Spotlite Lab",docs_url=None,redoc_url=None,openapi_url=None,lifespan=lifespan)
    app.state.store=store;app.state.manager=manager
    app.mount("/static",StaticFiles(directory=_STATIC),name="static")

    @app.middleware("http")
    async def protect(request:Request,call_next):
        host=request.headers.get("host","")
        if not re.fullmatch(r"(?:127\.0\.0\.1|localhost)(?::\d{1,5})?",host):
            return JSONResponse({"error":"Loopback host required."},status_code=403)
        origin=request.headers.get("origin")
        # A private file:// shortcut opens the static shell as a cross-site
        # top-level navigation. The URL fragment never reaches the server.
        # Keep all resources, API reads, frames and writes behind origin checks.
        launch_navigation = (
            request.method == "GET" and request.url.path == "/" and not request.url.query
            and origin in (None, "null")
            and request.headers.get("sec-fetch-mode") == "navigate"
            and request.headers.get("sec-fetch-dest") == "document"
        )
        if not launch_navigation and ((origin is not None and origin != "http://" + host)
                                      or request.headers.get("sec-fetch-site") == "cross-site"):
            return JSONResponse({"error":"Cross-origin request refused."},status_code=403)
        if request.method not in {"GET","HEAD"}:
            if request.headers.get("x-spotlite-lab")!="1":
                return JSONResponse({"error":"Lab request header required."},status_code=403)
            max_bytes=MAX_IMPORT if request.url.path=="/api/import" else 256*1024
            raw=request.headers.get("content-length","")
            if not raw.isdigit() or len(raw)>12 or not 0<int(raw)<=max_bytes:
                return JSONResponse({"error":"Request exceeds size limit or lacks length."},status_code=413)
        response=await call_next(request)
        response.headers["X-Content-Type-Options"]="nosniff"
        response.headers["Cross-Origin-Resource-Policy"]="same-origin"
        response.headers["X-Frame-Options"]="DENY"
        response.headers["Referrer-Policy"]="no-referrer"
        response.headers["Cache-Control"]="no-store"
        response.headers["Content-Security-Policy"]=("default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' blob: data:; connect-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
        return response

    @app.exception_handler(SpotliteError)
    async def sdk_error(request,exc):
        return JSONResponse({"error":str(exc)[:400]},status_code=400)

    @app.get("/")
    def index():return FileResponse(_STATIC/"index.html",media_type="text/html")

    @app.get("/api/state")
    def state():
        try:settings.validate_api();archive_ready=True
        except ConfigurationError:archive_ready=False
        try:
            from ..analytics.sr.models import available_device
            device=available_device()
        except Exception:device="cpu / neural unavailable"
        return {**store.state(),"capabilities":{"archive_configured":archive_ready,
            "vision_configured":bool(settings.openai_api_key),"vision_model":settings.openai_model,
            "device":device}}

    @app.get("/api/assets/{id}/preview")
    def preview(id:str,size:int=512):
        try:
            path=store.preview(id,size)
            return FileResponse(path,media_type="image/gif" if path.suffix==".gif" else "image/png")
        except (OSError,ValueError):
            raise HTTPException(400,"Could not render asset.") from None

    @app.get("/api/assets/{id}/download")
    def download(id:str):
        path=store.file(id)
        return FileResponse(path,filename=id+path.suffix,media_type="application/octet-stream")

    @app.get("/api/assets/{id}/geojson")
    def geojson(id:str):
        a=store.get(id)
        if a.get("kind")!="geojson":
            raise HTTPException(404,"No vector data.")
        return FileResponse(store.path(a),media_type="application/geo+json")

    class StartJob(BaseModel):
        model_config=ConfigDict(extra="forbid")
        kind:str
        inputs:list[str]
        options:dict[str,Any]=Field(default_factory=dict)
    @app.post("/api/jobs")
    def submit(job:StartJob):
        return manager.submit(job.kind,job.inputs,job.options)

    @app.get("/api/jobs/{id}")
    def job(id:str):return manager.get(id)

    @app.post("/api/import")
    async def upload(request:Request):
        if request.headers.get("content-type","").split(";")[0]!="application/octet-stream":
            raise HTTPException(415,"Send a trusted local TIFF as binary data.")
        label=unquote(request.headers.get("x-spotlite-name","Imported TIFF"))
        label=re.sub(r"[\x00-\x1f\x7f]","",label).replace("\\","/").split("/")[-1][:150] or "Imported TIFF"
        if int(request.headers["content-length"])>store.available_bytes():
            raise HTTPException(413,"Lab storage quota or free space limit reached.")
        id=uuid4().hex;folder=store.imports/id;folder.mkdir(mode=0o700)
        path=folder/"input.tif"
        try:
            total=0
            with path.open("xb") as out:
                os.chmod(path,0o600)
                async for block in request.stream():
                    total+=len(block)
                    if total>MAX_IMPORT:raise ImageryError("Import exceeds 128 MiB limit.")
                    out.write(block)
            from ..imagery.io import local_tiff
            local_tiff(path)
            asset=store.raster_asset(f"import-{id}",path,label,group="import",provenance="User-selected trusted local TIFF")
            store.add_result(folder,[asset],{})
            return store.public(asset)
        except Exception as exc:
            shutil.rmtree(folder,ignore_errors=True)
            if isinstance(exc,SpotliteError):raise
            raise ImageryError("Cannot import this local TIFF.") from None

    from .l1c import install_l1c
    l1c=install_l1c(app,store,settings)
    return app


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("runtime/lab"))
    p.add_argument("--port",type=int,default=8797)
    p.add_argument("--env-file",type=Path)
    p.add_argument("--find-l1c-demo",action="store_true",help="Find a trio or check existing orders. Never creates an order.")
    a=p.parse_args(argv)
    if not 1024<=a.port<=65535:p.error("Choose a non-privileged loopback port.")
    env=_env_file(a.env_file)
    if "SPOTLITE_CACHE_DIR" not in env:env["SPOTLITE_CACHE_DIR"]=str(a.root.resolve().parent/"cache")
    if "SPOTLITE_DEVICE" in env:os.environ["SPOTLITE_DEVICE"]=env["SPOTLITE_DEVICE"]
    settings=Settings.from_env(env)
    import uvicorn
    from .order_access import private_launch
    app = create_app(a.root,settings,find_l1c_demo=a.find_l1c_demo)
    with private_launch(app.state.l1c, a.port, show_l1c=a.find_l1c_demo) as link:
        if link:
            print(f"Private order-enabled browser entry: {link}", flush=True)
        uvicorn.run(app,host="127.0.0.1",port=a.port,access_log=False,log_level="warning",
                    limit_concurrency=32)

if __name__=="__main__":
    main()
