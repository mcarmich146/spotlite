"""Exercise the private staged demonstration through its ASGI interface.

Does not bind a socket, call the archive or send imagery to a vision provider.
Run after spotlite-stage. Requires the dev/lab extras. Neural runs opt-in.
"""
import argparse
import json
import time
from pathlib import Path

from fastapi.testclient import TestClient
from spotlite.config import Settings
from spotlite.lab.server import create_app
from spotlite.lab.store import write_json

def verify(root, neural, mosaic_only=False, animation_only=False):
    app=create_app(root,Settings(cache_dir=root.parent/"cache"))
    with TestClient(app,base_url="http://127.0.0.1:8797") as browser:
        initial=browser.get("/api/state")
        initial.raise_for_status()
        state=initial.json()
        demos=state["demos"]; pad=state["pad"]
        frames=[f["asset"] for f in pad["frames"] if f["complete"]]
        reg=demos["registration"]
        options={"method":"translation","max_shift":24,"threshold":30,"min_pixels":32}
        jobs=[
            ("mosaic","mosaic",demos["mosaic"],{"method":"first"}),
            ("mosaic-feather","mosaic",demos["mosaic"],{"method":"feather"}),
            ("mosaic-multidate","mosaic",demos["mosaic_temporal"],{"method":"first"}),
            ("mosaic-multidate-feather","mosaic",demos["mosaic_temporal"],{"method":"feather"}),
            ("translation","registration",[reg["reference"],reg["moving"]],options),
            ("affine","registration",[reg["reference"],reg["affine"]],{**options,"method":"affine"}),
            ("temporal","registration",reg["temporal"],options),
            ("composite","composite",demos["composite"],{"min_observations":2,"screen_clouds":False}),
            ("lanczos","sr",[demos["sr"]],{"method":"lanczos","scale":2,"mode":"fast","download_weights":False}),
            ("lanczos-window","sr",[demos["archive"]],{"method":"lanczos","scale":2,"mode":"fast","download_weights":False,"region":[1400,1200,512,512]}),
            ("quality","quality",[demos["sr"]],{"max_band_shift":5}),
            ("cloud-series","cloud_series",frames,{}),
            ("pad-change","temporal_change",demos["pad_change"],{"roi":[.25,.25,.75,.75],"threshold":15,"max_shift":24,"min_pixels":16}),
            ("sheet","contact_sheet",frames,{"columns":5,"tile_size":200}),
            ("animation","animation",demos["composite"],{"seconds":.65,"size":384}),
            ("chip","chip",[demos["sr"]],{"window":[96,96,256,256]}),
            ("cog","cog",[demos["sr"]],{}),
            ("false-color","false_color",[demos["sr"]],{"bands":[3,2,1],"lower":2,"upper":98}),
            ("index","index",[demos["sr"]],{"positive_band":2,"negative_band":1,"name":"normalized_difference"}),
            ("difference","difference",[reg["reference"],reg["moving"]],{"band":1}),
        ]
        if demos.get("animation"):
            a=demos["animation_settings"]
            jobs.append(("registered-animation","registered_animation",demos["animation"],
                {"method":"auto","reference_index":demos["animation"].index(a["reference"]),"roi":a["roi"],
                 "max_shift":32,"seconds":.65,"size":512,"match_tones":False}))
        if neural:
            jobs.extend((method,"sr",[demos["sr"]],{"method":method,"scale":2,"mode":"fast","download_weights":False})
                        for method in ["swinir","realesrgan"])
            jobs.extend((method+"-4x","sr",[demos["sr"]],{"method":method,"scale":4,"mode":"fast","download_weights":False})
                        for method in ["swinir","realesrgan"])
        # Refresh only mosaic examples without dropping other verified presets.
        report=root/"verification.json"
        if mosaic_only:
            jobs=[j for j in jobs if j[1]=="mosaic"]
        if animation_only:
            jobs=[j for j in jobs if j[1]=="registered_animation"]
            if not jobs:raise ValueError("No staged registration animation preset.")
        results=json.loads(report.read_text()) if (mosaic_only or animation_only) and report.exists() else {}
        for name,kind,inputs,options in jobs:
            response=browser.post("/api/jobs",headers={"X-Spotlite-Lab":"1"},
                json={"kind":kind,"inputs":inputs,"options":options})
            response.raise_for_status(); jid=response.json()["id"]
            deadline=time.monotonic()+600
            while time.monotonic()<deadline:
                job=browser.get("/api/jobs/"+jid).json()
                if job["status"] in ("complete","failed"):break
                time.sleep(.2)
            assert job["status"] in ("complete","failed"),f"{name} exceeded deadline"
            if job["status"]=="complete":
                for a in job["result"]["assets"]:
                    assert browser.get("/api/assets/"+a["id"]+"/download").status_code==200
                    if a["kind"] in ("raster","image"):
                        assert browser.get("/api/assets/"+a["id"]+"/preview?size=512").status_code==200
                    elif a["kind"]=="geojson":
                        assert browser.get("/api/assets/"+a["id"]+"/geojson").json()["type"]=="FeatureCollection"
            job["preset"]={"kind":kind,"inputs":inputs,"options":options}
            results[name]=job
            compact={k:v for k,v in job.items() if k not in ("result","created","id","preset")}
            if "result" in job:
                d=job["result"]["data"]
                if "report" in d:compact["report"]={k:v for k,v in d["report"].items() if k!="points"}
                if "mean_absolute_before" in d:compact.update(mae_before=d["mean_absolute_before"],mae_after=d["mean_absolute_after"])
                if kind=="quality":compact["quality"]=d
                if kind=="temporal_change":
                    compact["measured"]=sum(r["status"]=="measured" for r in d["rows"])
                    compact["compared"]=len(d["rows"])
                if kind=="mosaic":compact["coverage"]=d["coverage"];compact["overlap"]=d["overlap"]
                if kind=="cloud_series":
                    from collections import Counter
                    compact["screen_counts"]=Counter(r["status"] for r in d["rows"])
            print(name,json.dumps(compact),flush=True)
            write_json(root/"verification.json",results)
        return all(results[name]["status"]=="complete" for name,_,_,_ in jobs)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("runtime/lab"))
    p.add_argument("--neural",action="store_true")
    p.add_argument("--mosaic-only",action="store_true",help="Refresh the spatial mosaic presets only")
    p.add_argument("--animation-only",action="store_true",help="Refresh the registered animation preset only")
    args=p.parse_args()
    raise SystemExit(0 if verify(args.root.resolve(),args.neural,args.mosaic_only,args.animation_only) else 1)
