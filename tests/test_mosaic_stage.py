"""Regression tests for strict provenance and independent-date demo staging."""
from contextlib import closing
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import numpy as np
from spotlite.imagery.codecs import encode_image
from rasterio.transform import from_origin
from shapely.geometry import box, mapping

from spotlite.errors import ImageryError
from spotlite.lab.stage import (StageProfile, _asset,
    _mosaic_metadata, _mosaic_windows, _write_tiff, sha)


MOSAIC_REVIEW_KEYS=tuple(f"{n:024x}" for n in range(1,4))
PAD_SITE="fixture-site"
PROFILE=StageProfile("fixture-outcome","fixture-tile",PAD_SITE,"data/fixture-review/final","fixture.json",
                     MOSAIC_REVIEW_KEYS,("a","b"),("pad-001","pad-002"),"pad-001")


class ClearMosaicStageTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name)
        self.pad=root/"padpulse"; self.output=root/"lab"
        self.base=self.pad/"data/fixture-review/final"
        (self.base/"tiles").mkdir(parents=True)
        (self.output/"demo").mkdir(parents=True)
        self.db=self.pad/"data/viewer/viewer.sqlite"
        self.db.parent.mkdir(parents=True)
        self.assets=[]; self.rows=[]; self.tiles={}
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.executescript('''CREATE TABLE pad_site_outcomes (site_id,captured_at,outcome_id,cloud);
                CREATE TABLE newsat_l1b_products (scope,outcome,item,footprint);
                CREATE TABLE visual_gsd (scope,outcome,item,product);''')
            for i,(key,gsd) in enumerate(zip(MOSAIC_REVIEW_KEYS,(.78,.75,.77))):
                time=f"2026-01-0{i+1}T12:00:00Z"; outcome=f"outcome-{i}"
                item=f"{i}_QUICKVIEW_VISUAL_MS"
                size=96
                # Textured, dark RGB samples with exact complete coverage.
                rgb=np.random.default_rng(i).integers(15,90,(size,size,3),dtype=np.uint8)
                png=self.base/"tiles"/(key+".png");png.write_bytes(encode_image(rgb,"PNG"))
                self.rows.append(dict(key=key,source="newsat",time=time))
                self.tiles[key]=dict(method="quickview-visual-cog",product=gsd,
                    limited=False,size=size,sha256=sha(png))
                path=self.output/"demo"/f"source-{i}.tif"
                _write_tiff(path,rgb.transpose(2,0,1),np.ones((size,size),bool),
                            from_origin(600000,3550000,gsd,gsd),"EPSG:32615")
                self.assets.append(_asset(self.output,f"pad-{i}",path,f"source {i}",
                    group="pad",reviewed_key=key,source="NewSat",capture=time,
                    complete=True,product_gsd=gsd,ground_sampling_m=gsd))
                conn.execute("INSERT INTO pad_site_outcomes VALUES (?,?,?,?)",(PAD_SITE,time,outcome,.01))
                footprint=json.dumps(mapping(box(-100,25,-85,40)))
                conn.execute("INSERT INTO newsat_l1b_products VALUES (?,?,?,?)",("scope",outcome,item,footprint))
                conn.execute("INSERT INTO visual_gsd VALUES (?,?,?,?)",("scope",outcome,item,gsd))
        self.save_report()

    def save_report(self):
        (self.base/"mixed.json").write_text(json.dumps(self.rows))
        (self.base/"fixture.json").write_text(json.dumps({"reviewed":{"tiles":self.tiles}}))

    def test_provenance_and_strict_cloud(self):
        samples=_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)
        self.assertEqual(len({s['outcome'] for s in samples}),3)
        self.assertTrue(all(s['collection']=='quickview-visual' and s['source_chip_cloud_percent']==0 for s in samples))
        self.tiles[MOSAIC_REVIEW_KEYS[0]]["method"]="browse"
        self.save_report()
        with self.assertRaises(ImageryError):_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)

    def test_reject_excessive_gsd_and_cloud_metadata(self):
        key=MOSAIC_REVIEW_KEYS[0]
        self.tiles[key]["product"]=.81; self.save_report()
        with self.assertRaises(ImageryError):_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)
        self.tiles[key]["product"]=.78;self.save_report()
        with closing(sqlite3.connect(self.db)) as conn, conn:conn.execute("UPDATE pad_site_outcomes SET cloud=2")
        with self.assertRaises(ImageryError):_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)

    def test_reject_tampered_source(self):
        path=self.base/"tiles"/(MOSAIC_REVIEW_KEYS[0]+".png")
        path.write_bytes(encode_image(np.full((96,96,3),(255,0,0),dtype=np.uint8),'PNG'))
        with self.assertRaises(ImageryError):_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)

    def test_distinct_dates_and_coverage_geometry(self):
        with closing(sqlite3.connect(self.db)) as conn, conn:
            conn.execute("UPDATE pad_site_outcomes SET outcome_id='outcome-0' WHERE outcome_id='outcome-1'")
        with self.assertRaises(ImageryError):_mosaic_metadata(self.pad,self.output,self.assets,PROFILE)
        count=np.zeros((641,641),np.uint8)
        for win in _mosaic_windows(641,641):
            x,y,w,h=map(int,(win.col_off,win.row_off,win.width,win.height))
            count[y:y+h,x:x+w]+=1
        self.assertTrue((count>0).all())
        self.assertEqual(set(np.unique(count)),{1,2,3})
        self.assertGreater((count>1).mean(),.2)


if __name__=="__main__":unittest.main()
