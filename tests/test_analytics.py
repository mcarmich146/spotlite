import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import rasterio
from rasterio.transform import from_origin

from spotlite.analytics import registry, AnalyticsRegistry
from spotlite.analytics.cloud import assess_rgb
from spotlite.analytics.sr import SuperResolution
from spotlite.analytics.wellpad import Frame, detect
from spotlite.errors import AnalyticsError
from spotlite.imagery import normalized_difference, chip, mosaic


def write(path, arr, mask=None):
    arr = np.asarray(arr)
    if arr.ndim == 2:
        arr = arr[None]
    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(path,"w",driver="GTiff",width=arr.shape[2],height=arr.shape[1],
                       count=arr.shape[0],dtype=arr.dtype,crs="EPSG:32610",transform=from_origin(500000,5500000,.7,.7)) as out:
        out.write(arr)
        if mask is not None:
            out.write_mask(mask.astype("uint8")*255)


class AnalyticTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.d=Path(self.tmp.name)
        self.rng=np.random.default_rng(42)
    def tearDown(self):
        self.tmp.cleanup()
    def test_registry(self):
        r=AnalyticsRegistry()
        r.register("demo",lambda:42)
        self.assertEqual(r.run("demo"),42)
        with self.assertRaises(ValueError):
            r.register("chip",lambda:None)

    def test_sr_lanczos_mask_grid(self):
        arr=self.rng.integers(0,255,(3,64,63),dtype="uint8")
        mask=np.ones((64,63),bool);mask[:10,:10]=False
        src,dst=self.d/"in.tif",self.d/"out.tif"
        write(src,arr,mask)
        SuperResolution().run(src,dst,scale=2)
        with rasterio.open(dst) as out,rasterio.open(src) as orig:
            self.assertEqual(out.shape,(128,126))
            self.assertEqual(out.bounds,orig.bounds)
            self.assertAlmostEqual(out.res[0],.35)
            self.assertEqual(out.dataset_mask()[0,0],0)
            self.assertEqual(out.dataset_mask()[-1,-1],255)
            self.assertEqual(out.tags()["PROCESSOR"],"Lanczos")
        with self.assertRaises(Exception):
            SuperResolution().run(src,dst)

    def test_ndvi(self):
        src,dst=self.d/"band.tif",self.d/"index.tif"
        arr=np.stack([np.full((64,64),20,dtype="uint8"),np.full((64,64),60,dtype="uint8")])
        mask=np.ones((64,64),bool);mask[0,0]=False
        write(src,arr,mask)
        normalized_difference(src,dst,positive_band=2,negative_band=1,name="NDVI")
        with rasterio.open(dst) as out:
            self.assertAlmostEqual(out.read(1)[4,4],.5)
            self.assertEqual(out.dataset_mask()[0,0],0)

    def test_chip_and_mosaic(self):
        src,dst,out=self.d/"source.tif",self.d/"chip.tif",self.d/"mosaic.tif"
        write(src,np.full((3,64,64),70,dtype="uint8"))
        chip(src,dst,bounds=(500007,5499979,500021,5499993),bounds_crs="EPSG:32610")
        with rasterio.open(dst) as raster:
            self.assertTrue(20<=raster.width<=21)
        mosaic([dst],out)
        with rasterio.open(dst) as a,rasterio.open(out) as b:
            self.assertEqual(a.shape,b.shape)
            self.assertTrue(np.all(b.read()==70))

    def test_cog_and_difference(self):
        from spotlite.imagery import to_cog, difference
        a,b,c,d=[self.d/f"{i}.tif" for i in range(4)]
        write(a,np.full((64,64),10,dtype="uint8"))
        write(b,np.full((64,64),17,dtype="uint8"))
        to_cog(a,c)
        difference(c,b,d)
        with rasterio.open(c) as r:
            self.assertEqual(r.tags(ns="IMAGE_STRUCTURE")["LAYOUT"],"COG")
        with rasterio.open(d) as r:
            self.assertTrue(np.all(r.read(1)==7))

    def test_cloud_screen(self):
        clear=self.rng.integers(0,160,(300,300,3),dtype="uint8")
        cloudy=np.full((300,300,3),220,dtype="uint8")
        self.assertEqual(assess_rgb(clear)["status"],"clear")
        self.assertEqual(assess_rgb(cloudy)["status"],"cloud")
        self.assertEqual(assess_rgb(clear,np.zeros((300,300),bool))["status"],"unknown")

    def test_wellpad_screen_validation_and_resolution(self):
        a,b,c=[self.d/f"{i}.tif" for i in range(3)]
        arr=self.rng.integers(0,160,(3,300,300),dtype="uint8")
        write(a,arr);write(b,np.full_like(arr,220));write(c,arr)
        frames=[Frame(a,"2026-01-01",.7),Frame(b,"2026-01-02",.7),Frame(c,"2026-01-03",10,"Sentinel-2")]
        calls=[]
        def predictor(prompt,rows,schema):
            calls.extend([r["frame"] for r in rows])
            return {"observations":[dict(frame=r["frame"],phase="Drilling",confidence="high",evidence="Possible rig layout.",changed=True) for r in rows]}
        report=detect(frames,predictor=predictor)
        self.assertEqual(calls,[1,3])
        self.assertEqual([r["phase"] for r in report["observations"]],["Drilling","Uncertain","Uncertain"])
        self.assertNotIn("data:image",str(report))
        with self.assertRaises(AnalyticsError):
            detect(frames)
        with self.assertRaises(AnalyticsError):
            detect(frames,predictor=lambda *_:{"observations":[]})
        with rasterio.open(c,"r+") as raster:
            raster.transform=from_origin(501000,5500000,.7,.7)
        with self.assertRaises(AnalyticsError):
            detect(frames,predictor=predictor)

    @unittest.skipUnless(importlib.util.find_spec("scipy"),"scipy extra required")
    def test_registration(self):
        from scipy.ndimage import shift, gaussian_filter
        from spotlite.analytics.registration import estimate, coregister
        a=gaussian_filter(self.rng.normal(size=(128,128)),1)*40+128
        b=shift(a,(4,-6),order=1,mode="nearest")
        est=estimate(a,b,max_shift=15)
        self.assertAlmostEqual(est.dx,6,delta=.25)
        self.assertAlmostEqual(est.dy,-4,delta=.25)
        self.assertGreater(est.correlation,.85)
        src,mov,out=self.d/"a.tif",self.d/"b.tif",self.d/"reg.tif"
        write(src,a.astype("float32"));write(mov,b.astype("float32"))
        result=coregister(src,mov,out,max_shift=15)
        self.assertAlmostEqual(result.dx,6,delta=.25)
        with rasterio.open(out) as raster:
            self.assertEqual(raster.shape,a.shape)
            self.assertEqual(raster.tags()["PROCESSOR"],"phase_correlation_translation")
        with self.assertRaises(AnalyticsError):
            estimate(np.ones_like(a),np.ones_like(b),max_shift=15)


if __name__ == "__main__":
    unittest.main()
