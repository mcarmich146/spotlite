"""Bounded, credential-isolated HTTP range reader for rasterio's Python opener.

No provider URL is passed to GDAL. No attempt is made to silently fall back to
an unbounded whole-file transfer if Range or its response is unsupported.
"""
from collections import OrderedDict
from dataclasses import dataclass
from io import RawIOBase
from threading import RLock
import re
from .delivery import _open, resolve_delivery
from ..errors import APIError, ImageryError

_CONTENT_RANGE=re.compile(r"bytes (\d+)-(\d+)/(\d+)\Z")
_MAX_TILE_RANGES = 256
_MAX_COALESCED_BYTES = 4 * 1024**2


@dataclass(frozen=True)
class RangeStats:
    requests: int
    received_bytes: int
    object_bytes: int
    cache_hits: int


class RangeStore:
    """A per-read byte budget and bounded LRU shared by independent seek handles."""
    def __init__(self,fetch,*,max_bytes=64*1024**2,max_requests=256,block_size=256*1024,
                 cache_bytes=16*1024**2,max_object=1024**3):
        if not (type(max_bytes) is int and 1<=max_bytes<=256*1024**2 and
                type(max_requests) is int and 1<=max_requests<=2048 and
                type(block_size) is int and 1024<=block_size<=4*1024**2 and
                type(cache_bytes) is int and block_size<=cache_bytes<=64*1024**2 and
                type(max_object) is int and 1<=max_object<=8*1024**3):
            raise ValueError("Invalid range reader budget.")
        self.fetch=fetch;self.max_bytes=max_bytes;self.max_requests=max_requests
        self.block_size=block_size;self.cache_bytes=cache_bytes;self.max_object=max_object
        self._blocks=OrderedDict();self._lock=RLock()
        self.requests=self.received_bytes=self.cache_hits=0
        self.size=None;self.validator=None
        self._request(0,0)

    def _request(self,start,end):
        expected=end-start+1
        if self.requests>=self.max_requests or self.received_bytes+expected>self.max_bytes:
            raise APIError("COG range budget exceeded. Select a smaller window or coarser output.")
        self.requests+=1
        with self.fetch(start,end) as response:
            if response.status_code!=206 or response.headers.get("Content-Encoding","identity").lower()!="identity":
                raise APIError("Imagery storage did not return an unencoded partial response.")
            raw=response.headers.get("Content-Range","")
            match=_CONTENT_RANGE.fullmatch(raw) if len(raw)<=100 else None
            if not match:raise APIError("Missing or malformed imagery Content-Range.")
            a,b,total=map(int,match.groups())
            if (a,b)!=(start,end) or not end<total<=self.max_object or self.size not in (None,total):
                raise APIError("Imagery storage returned an unexpected range or object size.")
            identity=response.headers.get("ETag") or response.headers.get("Last-Modified")
            if not identity or len(identity)>1024:
                raise APIError("Range storage did not identify a stable imagery object.")
            if self.size is not None and self.validator!=identity:
                raise APIError("Imagery object changed during the range session.")
            if self.size is None:
                self.size=total;self.validator=identity
            content=bytearray()
            for chunk in response.iter_content(64*1024):
                content.extend(chunk);self.received_bytes+=len(chunk)
                if len(content)>expected or self.received_bytes>self.max_bytes:
                    raise APIError("Imagery range exceeds declared length or budget.")
            if len(content)!=expected:
                raise APIError("Imagery range response was truncated.")
        return bytes(content)

    def _prefetch(self, tiles):
        """Combine adjacent missing blocks for a known set of TIFF tiles.

        Tile offsets and lengths come from remote metadata. Validate the
        complete plan before any transfer. Preserve every existing cache
        entry and fall back to ordinary reads if the plan cannot fit.
        """
        if not 1 <= len(tiles) <= _MAX_TILE_RANGES:
            return False
        with self._lock:
            size = self.block_size
            capacity = self.cache_bytes // size
            needed = set()
            for offset, length in tiles:
                if (type(offset) is not int or type(length) is not int or offset < 0
                        or length < 1 or offset + length > self.size):
                    return False
                first, last = offset // size, (offset + length - 1) // size
                if last - first + 1 > capacity:
                    return False
                needed.update(range(first, last + 1))
                if len(needed) > capacity:
                    return False
            missing = sorted(needed.difference(self._blocks))
            if len(missing) + len(self._blocks) > capacity:
                return False

            # Never span cache hits or gaps between rows of a partial crop.
            spans = []
            for block in missing:
                left = block * size
                right = min(self.size, left + size) - 1
                if (spans and spans[-1][1] + 1 == left
                        and right - spans[-1][0] + 1 <= _MAX_COALESCED_BYTES):
                    spans[-1] = (spans[-1][0], right)
                else:
                    spans.append((left, right))
            if (len(spans) == len(missing) or self.requests + len(spans) > self.max_requests
                    or self.received_bytes + sum(b - a + 1 for a, b in spans) > self.max_bytes):
                return False
            for left, right in spans:
                # All range validation, object identity checks and accounting
                # stay in _request. Transport failures must propagate.
                payload = self._request(left, right)
                for pos in range(0, len(payload), size):
                    self._blocks[(left + pos) // size] = payload[pos:pos + size]
            return True

    def read(self,start,count):
        if type(start) is not int or type(count) is not int or start<0 or count<0:
            raise ValueError("Invalid range read.")
        if start>=self.size or count==0:return b""
        stop=min(self.size,start+count)
        if stop-start>self.max_bytes:
            raise APIError("Single COG read exceeds budget.")
        out=bytearray()
        with self._lock:
            for block in range(start//self.block_size,(stop-1)//self.block_size+1):
                left=block*self.block_size
                if block in self._blocks:
                    self.cache_hits+=1
                    data=self._blocks.pop(block)
                else:
                    data=self._request(left,min(self.size-1,left+self.block_size-1))
                self._blocks[block]=data
                while len(self._blocks)*self.block_size>self.cache_bytes:self._blocks.popitem(last=False)
                out.extend(data[max(start-left,0):min(stop-left,len(data))])
        return bytes(out)

    def handle(self):
        return RangeFile(self)

    def stats(self):
        return RangeStats(self.requests,self.received_bytes,self.size,self.cache_hits)


class RangeFile(RawIOBase):
    def __init__(self,store):
        super().__init__()
        self.store=store;self.position=0
    def readable(self):return True
    def seekable(self):return True
    def tell(self):
        self._checkClosed();return self.position
    def seek(self,offset,whence=0):
        self._checkClosed()
        if whence==0:position=offset
        elif whence==1:position=self.position+offset
        elif whence==2:position=self.store.size+offset
        else:raise ValueError("Invalid seek mode.")
        if position<0:raise ValueError("Negative seek.")
        self.position=position
        return self.position
    def read(self,size=-1):
        self._checkClosed()
        if size is None or size<0:size=max(0,self.store.size-self.position)
        result=self.store.read(self.position,size)
        self.position+=len(result)
        return result
    def readinto(self,buffer):
        value=self.read(len(buffer));buffer[:len(value)]=value;return len(value)


def _prefetch_rgb_tiles(store, src, window):
    """Plan native-resolution Quickview RGB or four-band tiles."""
    if src.dtypes not in (("uint8",) * 3, ("uint8",) * 4):
        return
    profile = src.profile
    tag = getattr(src, "get_tag_item", None)
    if not tag or not profile.get("tiled") or profile.get("interleave") != "pixel":
        return
    height, width = src.block_shapes[0]
    x, y, w, h = map(int, window.flatten())
    # Uncompressed TIFF readers can skip parts of a tile. Only batch these
    # when the window includes whole tiles, including clipped dataset edges.
    if profile.get("compress") in (None, "none") and (
            x % width or y % height or (x + w < src.width and w % width)
            or (y + h < src.height and h % height)):
        return
    cols = range(x // width, (x + w - 1) // width + 1)
    rows = range(y // height, (y + h - 1) // height + 1)
    if len(cols) * len(rows) > _MAX_TILE_RANGES:
        return
    tiles = []
    for row in rows:
        for col in cols:
            offset = tag(f"BLOCK_OFFSET_{col}_{row}", "TIFF", bidx=1)
            length = tag(f"BLOCK_SIZE_{col}_{row}", "TIFF", bidx=1)
            if any(not isinstance(v, str) or not re.fullmatch(r"[0-9]{1,10}", v) for v in (offset, length)):
                return
            tiles.append((int(offset), int(length)))
    store._prefetch(tiles)


def remote_chip(transport,item,destination,*,bounds=None,window=None,bounds_crs="EPSG:4326",
                max_side=1024,contract=None,max_bytes=64*1024**2):
    """Read an exact archive item's COG window through bounded private ranges.

    Bounds are spatial; window is x,y,width,height in source pixels. If neither
    is supplied, read a downsampled whole-tile overview. Native pixel grid
    remains georeferenced; resampling is explicitly captured in tags.
    """
    import math
    import numpy as np
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.windows import Window,from_bounds
    from rasterio.warp import transform_bounds
    from affine import Affine
    from ..imagery.io import atomic_tiff, bound_pixels
    if bounds is not None and window is not None:raise ValueError("Choose bounds or source-pixel window, not both.")
    if type(max_side) is not int or not 64<=max_side<=2048:raise ValueError("Choose max_side from 64–2048.")
    url=resolve_delivery(transport,item,contract)
    store=RangeStore(lambda a,b:_open(transport,url,contract,byte_range=(a,b)),max_bytes=max_bytes)
    if store.read(0,4) not in (b"II*\0",b"MM\0*",b"II+\0",b"MM\0+"):
        raise APIError("Archive object is not a TIFF.")
    # A private synthetic name prevents signed URLs and auth from entering any
    # rasterio/GDAL error. Auxiliary file probes are rejected by the opener.
    name="spotlite-private-range.tif"
    def opener(path,mode="rb"):
        if str(path)!=name or "w" in mode:raise FileNotFoundError("Only the selected raster exists.")
        return store.handle()
    try:
        with rasterio.Env(GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",GDAL_PAM_ENABLED="NO"),rasterio.open(name,opener=opener) as src:
            if src.driver!="GTiff" or not src.crs or src.count<1 or src.count>16:
                raise ImageryError("Expected a georeferenced TIFF with 1–16 bands.")
            if bounds is not None:
                if src.transform.b or src.transform.d:raise ImageryError("Spatial COG chip requires north-up raster.")
                if len(bounds)!=4 or any(not math.isfinite(x) for x in bounds):
                    raise ValueError("Invalid chip bounds.")
                b=transform_bounds(bounds_crs,src.crs,*bounds)
                w=from_bounds(*b,transform=src.transform)
                x,y=math.floor(w.col_off),math.floor(w.row_off)
                selected=Window(x,y,math.ceil(w.col_off+w.width)-x,math.ceil(w.row_off+w.height)-y)
            elif window is not None:
                if len(window)!=4 or any(type(v) is not int for v in window) or min(window[2:])<=0:
                    raise ValueError("Invalid source-pixel window.")
                selected=Window(*window)
            else:selected=Window(0,0,src.width,src.height)
            try:selected=selected.intersection(Window(0,0,src.width,src.height))
            except rasterio.errors.WindowError:raise ImageryError("Selection does not intersect tile.") from None
            scale=min(1,max_side/max(selected.width,selected.height))
            h,w=max(1,round(selected.height*scale)),max(1,round(selected.width*scale))
            bound_pixels(w,h,4_194_304)
            if w*h*sum(np.dtype(v).itemsize for v in src.dtypes)>128*1024**2:
                raise ImageryError("Select a smaller COG window: decoded samples exceed memory budget.")
            if (item.collection == "quickview-visual" and (bounds is not None or window is not None)
                    and scale == 1 and w * h >= 1_000_000):
                _prefetch_rgb_tiles(store, src, selected)
            data=src.read(window=selected,out_shape=(src.count,h,w),resampling=Resampling.average)
            mask=src.dataset_mask(window=selected,out_shape=(h,w),resampling=Resampling.nearest)
            tr=src.window_transform(selected) @ Affine.scale(selected.width/w,selected.height/h)
            profile=dict(driver="GTiff",width=w,height=h,count=src.count,dtype=data.dtype,crs=src.crs,
                         transform=tr,tiled=True,blockxsize=256,blockysize=256,compress="deflate")
            with atomic_tiff(destination,profile) as out:
                out.write(data);out.write_mask(mask)
                out.scales=src.scales;out.offsets=src.offsets
                out.update_tags(PROCESSOR="bounded_remote_chip",ITEM_ID=item.id,OUTCOME_ID=item.outcome_id,
                                COLLECTION=item.collection,CAPTURE_UTC=item.datetime,SOURCE_WINDOW=str(selected.flatten()),
                                SOURCE_SCALE=scale)
    except rasterio.errors.RasterioError:
        raise APIError("Could not read remote COG within range budget; check product support.") from None
    return store.stats()
