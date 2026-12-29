"""Generate a read-only, portable local preview of the staged lab.

The HTML embeds private display previews (RGB JPEG, diagnostic PNG), not original TIFFs. It does not call
the archive or vision provider and cannot launch actual jobs. Matching verified
examples are replayed explicitly as recorded output. Never upload this file or
mail it without imagery-sharing permission.
"""
from base64 import b64encode
import argparse
import json
from pathlib import Path
import tempfile
import os
from .store import LabStore
from .server import _STATIC
from ..imagery.visual import preview_rgb
from ..imagery.codecs import encode_image, read_png_rgba, canvas, paste_rgb


def generate(root,output):
    root=Path(root).resolve();output=Path(output).resolve()
    if not output.is_relative_to(root) or output.suffix.lower()!=".html":
        raise ValueError("Keep this private preview HTML under the lab runtime root.")
    store=LabStore(root)
    state=store.state()
    # Include only staged originals and outputs referenced by verified examples.
    # Earlier cache versions and unrelated imported user data are not embedded.
    allowed={a["id"] for a in state["assets"] if a.get("group") in ("pad","archive","sr","registration","mosaic")
             and not a["id"].startswith(("r-","import-"))}
    for example in state["examples"].values():
        allowed.update(a["id"] for a in example["result"]["assets"])
    state["assets"]=[a for a in state["assets"] if a["id"] in allowed]
    state["capabilities"]=dict(archive_configured=False,vision_configured=False,vision_model="Offline",
                               device="recorded",offline=True)
    previews={}
    for a in state["assets"]:
        id=a["id"];kind=a.get("kind","raster")
        if kind=="raster":
            image=preview_rgb(store.file(id),512 if a.get("group")=="pad" else 1024)
            if a.get("bands",0)>=3:
                # Offline artifact is a display preview, not the source.
                # Composite nodata against the application's background.
                base=canvas(image.width,image.height,(12,22,23));paste_rgb(base,image.pixels)
                data=encode_image(base,"JPEG",quality=84,optimize=True);fmt="jpeg"
            else:
                data=encode_image(image.pixels,"PNG",compress_level=6);fmt="png"
        elif kind=="image":
            path=store.file(id)
            if path.stat().st_size>24*1024**2:continue
            if path.suffix==".gif":data=path.read_bytes();fmt="gif"
            else:
                image=read_png_rgba(path,max_pixels=40_000_000)
                data=encode_image(image[:,:,:3],"JPEG",quality=84,optimize=True);fmt="jpeg"
        else:continue
        previews[id]="data:image/"+fmt+";base64,"+b64encode(data).decode()
    # Escape script closing tags in all data, including labels from manifests.
    embedded=json.dumps({"state":state,"previews":previews},separators=(",",":"),allow_nan=False)
    embedded=embedded.replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    html=(_STATIC/"index.html").read_text().replace(
        '<link rel="stylesheet" href="/static/style.css">',"<style>"+(_STATIC/"style.css").read_text()+"</style>").replace(
        '<link rel="icon" href="/static/icon.png" type="image/png">','<meta http-equiv="Content-Security-Policy" content="default-src \'none\'; script-src \'unsafe-inline\'; style-src \'unsafe-inline\'; img-src data: blob:; object-src \'none\'; base-uri \'none\'; form-action \'none\'">')
    html=html.replace('<link rel="stylesheet" href="/static/l1c.css">',
        "<style>"+(_STATIC/"l1c.css").read_text()+"</style>")
    html=html.replace('<script src="/static/l1c.js" defer></script>',
        "<script>"+(_STATIC/"l1c.js").read_text()+"</script>")
    html=html.replace('<script src="/static/pad-registration.js" defer></script>',
        "<script>"+(_STATIC/"pad-registration.js").read_text()+"</script>")
    html=html.replace('<script src="/static/app.js" defer></script>',
        "<script>window.SPOTLITE_OFFLINE="+embedded+";</script><script>"+(_STATIC/"app.js").read_text()+"</script>")
    with tempfile.NamedTemporaryFile(dir=output.parent,mode="w",encoding="utf-8",delete=False) as f:
        tmp=Path(f.name);f.write(html)
    try:os.replace(tmp,output)
    finally:tmp.unlink(missing_ok=True)
    return output.stat().st_size


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("runtime/lab"))
    p.add_argument("--output",type=Path)
    a=p.parse_args(argv)
    output=a.output or a.root/"Spotlite Lab - Offline Preview.html"
    print(f"Private offline preview: {output} ({generate(a.root,output)/1024**2:.1f} MiB)")

if __name__=="__main__":
    main()
