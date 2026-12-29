"""Animation registration, quality gates, and archive-selection regression tests."""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
from scipy.ndimage import gaussian_filter, shift
import cv2
from shapely.geometry import box, mapping
import rasterio
from rasterio.transform import from_origin, from_bounds

from spotlite.analytics.animation import registered_animation
from spotlite.lab.harbor import LONG_BEACH_BBOX, select_captures, fetch_harbor
from spotlite.errors import ImageryError


def write(path,rgb,crs="EPSG:32611",transform=None,mask=None):
    h,w=rgb.shape[:2]
    with rasterio.open(path,"w",driver="GTiff",width=w,height=h,count=3,dtype="uint8",crs=crs,
                       transform=transform or from_origin(388000,3735000,.8,.8)) as dst:
        dst.write(rgb.transpose(2,0,1));dst.write_mask(np.ones((h,w),np.uint8)*255 if mask is None else mask.astype(np.uint8)*255)
    return path


def item(day,idx,cloud=.1,gsd=.75,geometry=None,outcome=None):
    return SimpleNamespace(datetime=f"2026-01-{day:02}T12:00:00Z",id=f"item-{idx}",outcome_id=outcome or f"outcome-{idx}",
        cloud_cover=cloud,gsd=gsd,collection="quickview-visual",geometry=geometry or mapping(box(*LONG_BEACH_BBOX)))


class AnimationTests(unittest.TestCase):
    def test_known_shifts_and_bad_match(self):
        rng=np.random.default_rng(0);texture=gaussian_filter(rng.normal(0,1,(256,256)),.85)
        base=np.clip(110+texture*110,0,255).astype(np.uint8)
        rgb=np.stack([base,base,base],axis=-1)
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);a=write(root/"ref.tif",rgb)
            b=write(root/"moving.tif",shift(rgb.astype(float),(-5.5,7.25,0),order=1).clip(0,255).astype(np.uint8))
            c=write(root/"other.tif",np.zeros_like(rgb)+70)
            d=write(root/"third.tif",shift(rgb.astype(float),(3.25,-4.5,0),order=1).clip(0,255).astype(np.uint8))
            result=registered_animation([a,b,c,d],["anchor","shift one","unrelated","shift two"],root,
                 method="translation",max_shift=16,roi=(.1,.1,.9,.9),size=256,seconds=.2)
            self.assertEqual(result["frame_count"],3);self.assertEqual(result["excluded"],1)
            self.assertGreater(result["common_coverage"],.85)
            for row,dx,dy in [(result['rows'][1],-7.25,5.5),(result['rows'][3],4.5,-3.25)]:
                self.assertAlmostEqual(row['dx'],dx,delta=.65);self.assertAlmostEqual(row['dy'],dy,delta=.65)
                self.assertGreater(row['correlation'],.8)
                self.assertGreater(row['correlation'],row['correlation_before'])
            for name in ('original.gif','stabilized.gif','comparison.gif'):
                raw=(root/name).read_bytes()
                self.assertIn(raw[:6],(b"GIF87a",b"GIF89a"))
                ok,im=cv2.imdecodeanimation(np.frombuffer(raw,dtype=np.uint8))
                self.assertTrue(ok);self.assertEqual(len(im.frames),3)
                self.assertEqual(list(im.durations),[200]*3);self.assertEqual(im.loop_count,0)
                self.assertEqual(im.frames[0].shape[1],518 if name=='comparison.gif' else 256)

    def test_archive_selection_distinct_dates_and_full_cover(self):
        bad=mapping(box(-120,30,-119,31))
        rows=[item(1,1),item(1,2,cloud=.02),item(2,3,geometry=bad),item(3,4),item(4,5,outcome='outcome-4'),item(5,6),item(9,7)]
        selected=select_captures(rows,LONG_BEACH_BBOX,3)
        self.assertEqual([x.id for x in selected[:3]],['item-2','item-6','item-7'])
        self.assertEqual(len({x.datetime[:10] for x in selected}),len(selected))
        self.assertNotIn('item-3',[x.id for x in selected])

    def test_fetch_harbor_uses_bounded_cog_and_rejects_partial(self):
        class Client:
            def search(self,**kwargs):
                assert kwargs['collection']=='quickview-visual' and kwargs['max_gsd']==.8
                return [item(d,d) for d in range(1,6)]
            def download_chip(self,outcome_id,item_id,path,**kwargs):
                assert kwargs['bounds']==LONG_BEACH_BBOX and kwargs['max_side']==1536 and kwargs['max_bytes']==32*1024**2
                rgb=np.random.default_rng(2).integers(15,90,(96,96,3),dtype=np.uint8)
                write(path,rgb,crs='EPSG:4326',transform=from_bounds(*LONG_BEACH_BBOX,96,96),
                      mask=np.zeros((96,96),bool) if item_id=='item-1' else None)
                return SimpleNamespace(received_bytes=12345)
        with tempfile.TemporaryDirectory() as td:
            frames,report=fetch_harbor(Client(),td,start='2026-01-01',end='2026-01-31',max_frames=3)
            self.assertEqual(len(frames),3);self.assertEqual(report['failed_dates'],['2026-01-01'])
            self.assertEqual(len({f['outcome'] for f in frames}),3)
            self.assertTrue(all(f['collection']=='quickview-visual' for f in frames))
            self.assertFalse((Path(td)/'harbor-00.tif').exists())
            with self.assertRaises(ImageryError):fetch_harbor(Client(),td,start='2020-01-01',end='2026-01-31')


if __name__=='__main__':unittest.main()
