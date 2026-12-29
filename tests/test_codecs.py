"""Synthetic codec and metadata regression checks independent of Pillow."""
import io
import struct
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import zlib

import cv2
import numpy as np
from rasterio.io import MemoryFile

from spotlite.errors import ImageryError
from spotlite.imagery.codecs import (PNG_SIGNATURE, PreviewImage, box_rgba, canvas,
                                     encode_gif, encode_image, label_rgb, paste_rgb,
                                     read_png_rgba, resize)
from spotlite.analytics.cloud import assess_rgb


class CodecTests(unittest.TestCase):
    def test_rgba_exact_png_roundtrip_and_rgb_channel_order(self):
        a=np.zeros((12,18,4),dtype=np.uint8)
        a[:]=[223,47,13,255]; a[0,0]=[26,80,193,0]; a[1,1,3]=128
        stream=io.BytesIO(); image=PreviewImage(a); image.save(stream)
        self.assertEqual(image.size,(18,12)); self.assertEqual(image.mode,"RGBA")
        self.assertTrue(np.array_equal(np.asarray(image),a))
        # Independent GDAL PNG reader verifies channel order and untouched alpha.
        with MemoryFile(stream.getvalue()) as file,file.open(driver="PNG") as src:
            self.assertTrue(np.array_equal(src.read().transpose(1,2,0),a))
        with TemporaryDirectory() as folder:
            p=Path(folder)/"preview.png";image.save(p)
            self.assertTrue(np.array_equal(read_png_rgba(p),a))

    def test_png_preflight_rejects_wrong_formats_and_oversize_before_native_decode(self):
        with TemporaryDirectory() as folder:
            p=Path(folder)/"test.png"
            p.write_bytes(encode_image(canvas(18,12,(223,47,13)),"JPEG"))
            with patch("cv2.imdecode") as decode:
                with self.assertRaises(ImageryError):read_png_rgba(p)
                decode.assert_not_called()
            ihdr=struct.pack(">IIBBBBB",4001,4001,8,2,0,0,0)
            p.write_bytes(PNG_SIGNATURE+struct.pack(">I",len(ihdr))+b"IHDR"+ihdr+
                          struct.pack(">I",zlib.crc32(b"IHDR"+ihdr)))
            with patch("cv2.imdecode") as decode:
                with self.assertRaises(ImageryError):read_png_rgba(p)
                decode.assert_not_called()
            p.write_bytes(encode_image(canvas(18,12,(223,47,13)),"PNG"))
            with self.assertRaises(ImageryError):read_png_rgba(p,max_pixels=100)

    def test_color_and_coverage_preserved_in_composite_and_box_resize(self):
        a=np.zeros((4,4,4),dtype=np.uint8);a[:]=[215,35,15,255]
        a[0,0]=[0,255,255,0]
        b=box_rgba(a,(2,2));self.assertEqual(b[0,0,3],192)
        np.testing.assert_allclose(b[0,0,:3],a[0,1,:3],atol=2)
        self.assertTrue(np.array_equal(b[1,1],a[3,3]))
        target=canvas(4,4,(8,16,24));paste_rgb(target,a)
        self.assertTrue(np.array_equal(target[0,0],[8,16,24]))
        self.assertTrue(np.array_equal(target[0,1],[215,35,15]))
        red=canvas(50,30,(250,0,0));up=resize(red,(100,60),"lanczos")
        self.assertEqual(up.shape,(60,100,3));self.assertTrue(np.array_equal(up[10,10],red[10,10]))
        panel=canvas(100,32,(8,16,24));label_rgb(panel,"Frame 01",(5,4))
        self.assertTrue(np.any(panel[4:18,5:]!=np.array([8,16,24])))
        self.assertTrue(np.all(panel[:3]==np.array([8,16,24])))

    def test_jpeg_and_gif_color_timing_no_source_metadata(self):
        a=canvas(32,24,(240,18,30));b=canvas(32,24,(24,36,225))
        raw=encode_image(a,"JPEG",quality=90,optimize=True)
        self.assertNotIn(b"Exif\0\0",raw)
        with MemoryFile(raw) as file,file.open(driver="JPEG") as src:
            np.testing.assert_allclose(src.read()[:,10,10],[240,18,30],atol=4)
        raw=encode_gif([a,b],duration=650,loop=0)
        self.assertEqual(raw[:6],b"GIF89a")
        ok,gif=cv2.imdecodeanimation(np.frombuffer(raw,np.uint8));self.assertTrue(ok)
        self.assertEqual(gif.loop_count,0);self.assertEqual(list(gif.durations),[650,650])
        self.assertEqual(len(gif.frames),2)
        # GIF is an indexed-color, Floyd-dithered display, not a scientific raster.
        # Check regional color means rather than requiring lossless per-pixel samples.
        np.testing.assert_allclose(gif.frames[0][:,:,:3][:,:,::-1].mean((0,1)),a.mean((0,1)),atol=4)
        np.testing.assert_allclose(gif.frames[1][:,:,:3][:,:,::-1].mean((0,1)),b.mean((0,1)),atol=4)

    def test_cloud_screen_stays_conservative_with_transparent_borders(self):
        white=canvas(500,500,(220,220,220)); dark=canvas(500,500,(30,70,35))
        self.assertEqual(assess_rgb(white)["status"],"cloud")
        self.assertEqual(assess_rgb(dark)["status"],"clear")
        mask=np.ones((500,500),bool);mask[:200]=False
        self.assertEqual(assess_rgb(dark,mask)["status"],"unknown")
