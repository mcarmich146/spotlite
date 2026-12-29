"""Offline processor and local lab integration/security regression tests."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import rasterio
from rasterio.transform import from_origin
from scipy.ndimage import gaussian_filter, shift
from fastapi.testclient import TestClient

from spotlite.analytics import registry
from spotlite.analytics.registration import estimate_affine
from spotlite.analytics.change import regions
from spotlite.analytics.composite import temporal_median
from spotlite.imagery.transforms import mosaic, pixel_chip
from spotlite.imagery.visual import pansharpen
from spotlite.config import Settings
from spotlite.errors import APIError, ImageryError
from spotlite.lab.store import LabStore, digest, write_json
from spotlite.lab.server import create_app
from spotlite.api.range_io import RangeStore, remote_chip
from spotlite.api.delivery import _open
from spotlite.api.catalog import Item

from test_api import Response, Session, feature, SETTINGS
from spotlite import SatellogicClient


def write(path,data,*,mask=None,x=500000,y=5500000,res=.7):
    data=np.asarray(data)
    if data.ndim==2:data=data[None]
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True),rasterio.open(
        path,"w",driver="GTiff",width=data.shape[2],height=data.shape[1],count=data.shape[0],
        dtype=data.dtype,crs="EPSG:32610",transform=from_origin(x,y,res,res),tiled=True,
        blockxsize=128,blockysize=128,compress="deflate") as out:
        out.write(data)
        if mask is not None:out.write_mask(np.asarray(mask,dtype="uint8")*255)
    return path


def partial(raw,a,b,etag='"v1"'):
    return Response(status=206,headers={"Content-Range":f"bytes {a}-{b}/{len(raw)}",
        "ETag":etag,"Content-Encoding":"identity"},binary=raw[a:b+1])


class RangeTests(unittest.TestCase):
    def test_random_read_cache_and_seek(self):
        raw=bytes(range(256))*32
        calls=[]
        def fetch(a,b):
            calls.append((a,b));return partial(raw,a,b)
        r=RangeStore(fetch,block_size=1024,cache_bytes=2048,max_bytes=4096)
        self.assertEqual(r.read(1150,133),raw[1150:1283])
        self.assertEqual(r.read(1200,25),raw[1200:1225])
        with r.handle() as h:
            h.seek(-60,2);self.assertEqual(h.read(100),raw[-60:])
        self.assertEqual(r.stats().cache_hits,1)
        self.assertEqual(r.stats().received_bytes,2049)
        self.assertEqual(calls,[(0,0),(1024,2047),(7168,8191)])

    def test_range_rejects_full_truncation_encoding_changed_version(self):
        raw=b"a"*4096
        for response in [Response(binary=raw),
                         Response(status=206,headers={"Content-Range":"bytes 0-0/4096"},binary=b""),
                         Response(status=206,headers={"Content-Range":"bytes 0-0/4096","Content-Encoding":"gzip"},binary=b"a"),
                         Response(status=206,headers={"Content-Range":"bytes 1-1/4096"},binary=b"a")]:
            with self.subTest(headers=response.headers),self.assertRaises(APIError):
                RangeStore(lambda *_:response)
        r=RangeStore(lambda a,b:partial(raw,a,b,'"v1"' if a==b else '"v2"'),block_size=1024)
        with self.assertRaises(APIError):r.read(1,1)
        r=RangeStore(lambda a,b:partial(raw,a,b),block_size=1024,max_bytes=1000)
        with self.assertRaises(APIError):r.read(1,1)

    def test_range_redirect_credential_isolation(self):
        c=SatellogicClient(SETTINGS,session=Session())
        x=Session(Response(status=302,headers={"Location":"https://bucket.s3.amazonaws.com/a"}))
        y=Session(partial(b"abc",0,0))
        with patch("spotlite.api.delivery.requests.Session",side_effect=[x,y]):
            with _open(c._transport,"https://api.satellogic.com/assets/c/i/a",None,byte_range=(0,0)):pass
        self.assertIn("authorizationToken",x.calls[0][2]["headers"])
        self.assertEqual(y.calls[0][2]["headers"],{"Range":"bytes=0-0","Accept-Encoding":"identity"})

    def test_remote_cog_crop_uses_range_opener(self):
        rng=np.random.default_rng(19)
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);arr=rng.integers(0,255,(3,1024,1024),dtype="uint8")
            src=write(d/"source.tif",arr);raw=src.read_bytes()
            item=Item.parse(feature(),"quickview-visual")
            with patch("spotlite.api.range_io._open",side_effect=lambda transport,url,contract,byte_range:partial(raw,*byte_range)):
                stats=remote_chip(None,item,d/"chip.tif",window=[200,200,64,64],max_side=64)
            self.assertLess(stats.received_bytes,len(raw))
            with rasterio.open(d/"chip.tif") as r:
                np.testing.assert_array_equal(r.read(),arr[:,200:264,200:264])
                self.assertEqual(r.shape,(64,64))
                self.assertAlmostEqual(r.bounds.left,500140)
                self.assertEqual(r.tags()["ITEM_ID"],"tile1")


class ProcessorTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.d=Path(self.tmp.name)
    def tearDown(self):self.tmp.cleanup()

    def test_affine_tie_accuracy_and_flat_rejection(self):
        rng=np.random.default_rng(42)
        ref=(gaussian_filter(rng.normal(size=(320,320)),1)*50+128).astype("float32")
        moving=shift(ref,(-3,5),order=1,mode="nearest")
        report=estimate_affine(ref,moving,max_shift=15)
        self.assertAlmostEqual(report.dx,-5,delta=.5);self.assertAlmostEqual(report.dy,3,delta=.5)
        self.assertGreater(report.correlation,.80)
        self.assertLess(report.rmse_pixels,1)
        with self.assertRaises(Exception):estimate_affine(np.ones_like(ref),np.ones_like(ref))

    def test_change_signed_polygon_and_minimum_area(self):
        data=np.zeros((64,64),dtype="float32");data[10:20,10:20]=40
        data[30:35,30:35]=-70;data[1,1]=80
        src=write(self.d/"difference.tif",data)
        output,geo=self.d/"regions.tif",self.d/"regions.geojson"
        report=regions(src,output,geo,threshold=30,min_pixels=10)
        self.assertEqual(report.changed_pixels,125);self.assertEqual(report.regions,2)
        with rasterio.open(output) as r:
            self.assertEqual(r.read(1)[1,1],0);self.assertEqual(r.read(1)[12,12],1)
            self.assertEqual(r.read(1)[31,31],-1)
        features=json.loads(geo.read_text())["features"]
        self.assertEqual({f["properties"]["direction"] for f in features},{"increase","decrease"})

    def test_mosaic_masks_feather_and_support(self):
        a=write(self.d/"a.tif",np.zeros((3,64,64),dtype="uint8"))
        b=write(self.d/"b.tif",np.full((3,64,64),100,dtype="uint8"),x=500000+32*.7)
        for method in ["first","feather"]:
            out=self.d/(method+".tif");support=self.d/(method+"-support.tif")
            mosaic([a,b],out,method=method,support_path=support)
            with rasterio.open(out) as r,rasterio.open(support) as c:
                self.assertEqual(r.shape,(64,96));self.assertEqual(int(r.dataset_mask().min()),255)
                self.assertEqual(int(c.read(1)[32,40]),2)
                self.assertEqual(int(c.read(1)[32,20]),1)
                pixel=int(r.read(1)[32,48])
                if method=="first":self.assertEqual(pixel,0)
                else:self.assertTrue(0<pixel<100)
        shifted=write(self.d/"bad.tif",np.ones((3,32,32),dtype="uint8"),x=500000+.25)
        with self.assertRaises(ImageryError):mosaic([a,shifted],self.d/"bad-output.tif")

    def test_temporal_median_support_masks(self):
        mask=np.ones((64,64),bool);mask[:10,:10]=False
        paths=[write(self.d/f"{i}.tif",np.full((3,64,64),val,dtype="uint8"),mask=mask if i==1 else None)
               for i,val in enumerate((10,20,30))]
        out,support=self.d/"median.tif",self.d/"support.tif"
        report=temporal_median(paths,paths[0],out,support,min_observations=3)
        self.assertAlmostEqual(report.valid_fraction,1-100/4096)
        with rasterio.open(out) as r,rasterio.open(support) as c:
            self.assertEqual(r.read(1)[40,40],20);self.assertEqual(r.dataset_mask()[0,0],0)
            self.assertEqual(c.read(1)[0,0],2)

    def test_local_temporal_change_separates_roi_from_background(self):
        from spotlite.analytics.temporal import scan
        rng=np.random.default_rng(8)
        tex=np.clip(gaussian_filter(rng.normal(size=(256,256)),.8)*70+65,0,150)
        base=np.stack([tex,tex*.85,tex*.65]).astype("uint8")
        changed=base.copy();changed[:,96:160,96:160]=np.minimum(changed[:,96:160,96:160].astype("int16")+70,255)
        moved=np.stack([shift(b,(2,-4),order=1,mode="nearest") for b in changed])
        reference=write(self.d/"reference.tif",base)
        same=write(self.d/"same.tif",base)
        modified=write(self.d/"changed.tif",moved)
        report=scan(reference,[same,modified])
        a,b=report["rows"]
        self.assertEqual(a["status"],"measured")
        self.assertEqual(b["status"],"measured")
        self.assertLess(a["change_fraction"],.01)
        self.assertGreater(b["change_fraction"],.15)
        self.assertLess(b["background_fraction"],.05)
        self.assertAlmostEqual(b["dx"],4,delta=.5)

    def test_registry_named_index_and_preserving_crop(self):
        arr=np.stack([np.full((64,64),20,dtype="uint8"),np.full((64,64),60,dtype="uint8"),np.full((64,64),40,dtype="uint8")])
        src=write(self.d/"bands.tif",arr)
        reg=self.d/"index.tif";registry.run("normalized_difference",src,reg,positive_band=2,negative_band=1,name="NDVI")
        with rasterio.open(reg) as r:self.assertAlmostEqual(r.read(1)[0,0],.5)
        dst=self.d/"chip.tif";pixel_chip(src,dst,window=[4,8,16,16])
        with rasterio.open(dst) as r:self.assertEqual(r.shape,(16,16));self.assertAlmostEqual(r.bounds.left,500002.8)
        pan=write(self.d/"pan.tif",np.full((64,64),40,dtype="uint8"))
        fused=self.d/"fusion.tif";pansharpen(src,pan,fused)
        with rasterio.open(fused) as r:self.assertEqual(r.tags()["QUANTITATIVE"],"false")


class LabTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name).resolve()
        self.source=write(self.root/"source.tif",np.full((3,96,96),100,dtype="uint8"))
        store=LabStore(self.root)
        source=store.raster_asset("source",self.source,"Test image",group="sr")
        write_json(self.root/"manifest.json",{"assets":[source]})
        self.settings=Settings(cache_dir=self.root/"cache")
    def tearDown(self):self.tmp.cleanup()
    def browser(self,app=None):return TestClient(app or create_app(self.root,self.settings),base_url="http://127.0.0.1:8797")
    def job(self,browser,kind,inputs,options=None):
        resp=browser.post("/api/jobs",headers={"X-Spotlite-Lab":"1"},
                          json={"kind":kind,"inputs":inputs,"options":options or {}})
        resp.raise_for_status();id=resp.json()["id"]
        for _ in range(500):
            j=browser.get("/api/jobs/"+id).json()
            if j["status"] in ("complete","failed"):return j
            time.sleep(.01)
        self.fail("Job did not finish.")
    def test_api_local_security_and_private_metadata(self):
        with self.browser() as c:
            self.assertEqual(c.get("/api/state",headers={"Host":"evil.test"}).status_code,403)
            self.assertEqual(c.get("/api/state",headers={"Origin":"https://evil.test"}).status_code,403)
            self.assertEqual(c.get("/api/state",headers={"Sec-Fetch-Site":"cross-site"}).status_code,403)
            state=c.get("/api/state");self.assertEqual(state.status_code,200)
            self.assertNotIn("sha256",state.text);self.assertNotIn(str(self.root),state.text)
            self.assertIn("frame-ancestors 'none'",state.headers["Content-Security-Policy"])
            self.assertEqual(c.post("/api/jobs",json={"kind":"quality","inputs":["source"]}).status_code,403)
            headers={"X-Spotlite-Lab":"1"}
            self.assertEqual(c.post("/api/jobs",headers=headers,json={"kind":"mosaic","inputs":["source"],"options":{"path":"/tmp/test"}}).status_code,400)
            self.assertEqual(c.post("/api/jobs",headers=headers,json={"kind":"wellpad","inputs":["source"]}).status_code,400)
            self.assertEqual(c.get("/api/assets/not-an-asset/download").status_code,400)
            self.assertEqual(c.post("/api/import",headers={**headers,"Content-Type":"application/octet-stream"},content=b"not a TIFF").status_code,400)
            self.assertEqual(list((self.root/"imports").iterdir()),[])
    def test_verified_cache_survives_restart_and_source_mutation_refused(self):
        opts={"window":[0,0,64,64]}
        with self.browser() as c:
            job=self.job(c,"chip",["source"],opts)
            self.assertEqual(job["status"],"complete")
            aid=job["result"]["data"]["output"]
            self.assertEqual(c.get(f"/api/assets/{aid}/preview?size=256").status_code,200)
            self.assertEqual(c.get(f"/api/assets/{aid}/download").status_code,200)
            again=self.job(c,"chip",["source"],opts);self.assertTrue(again["cached"])
        with self.browser() as c:
            again=self.job(c,"chip",["source"],opts);self.assertTrue(again["cached"])
            self.assertEqual(again["result"]["data"]["output"],aid)
            with self.source.open("ab") as f:f.write(b"changed")
            failed=self.job(c,"chip",["source"],opts)
            self.assertEqual(failed["status"],"failed");self.assertIn("changed",failed["error"])
    def test_manifest_id_and_fingerprint_safety(self):
        store=LabStore(self.root)
        a=dict(store.get("source"));a["id"]="other";a["sha256"]="../../bad"
        with self.assertRaises(ImageryError):store._register(a)
        a["sha256"]=digest(self.source);a["path"]="../outside.tif"
        with self.assertRaises(ImageryError):store._register(a)
        a["path"]="source.tif"
        with self.assertRaises(ImageryError):store._register_many([a,a])
        self.assertNotIn("other",store.assets)
    def test_registration_outputs_have_distinct_ids(self):
        rng=np.random.default_rng(12);data=np.clip(gaussian_filter(rng.normal(size=(256,256)),1)*60+128,0,255).astype("uint8")
        ref=write(self.root/"ref.tif",data)
        mov=write(self.root/"mov.tif",shift(data,(3,-5),order=1,mode="nearest"))
        store=LabStore(self.root)
        write_json(self.root/"manifest.json",{"assets":[store.raster_asset("ref",ref,"Ref"),store.raster_asset("mov",mov,"Mov")]})
        with self.browser() as c:
            result=self.job(c,"registration",["ref","mov"],{"method":"translation","max_shift":15,"threshold":30,"min_pixels":16})
            self.assertEqual(result["status"],"complete",result)
            d=result["result"]["data"]
            self.assertNotEqual(d["regions"],d["vectors"])
            self.assertEqual(c.get(f"/api/assets/{d['vectors']}/geojson").json()["type"],"FeatureCollection")


if __name__=="__main__":unittest.main()
