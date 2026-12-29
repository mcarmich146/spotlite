"""Read-only, bounded archive retrieval for the Long Beach Harbor example."""
from pathlib import Path
from ..errors import APIError, ImageryError
from ..api.catalog import timestamp

# Approximately 1.2 km square in Middle Harbor; the actual archive footprint
# must cover the AOI before any imagery is retrieved.
LONG_BEACH_BBOX=(-118.2240,33.7433,-118.2114,33.7545)


def select_captures(items,bounds,limit):
    """Unique UTC dates and outcomes with full-cover footprints, spread in time."""
    from shapely.geometry import box,shape
    import numpy as np
    aoi=box(*bounds);by_day={};seen_outcomes=set()
    ranked=sorted(items,key=lambda i:(i.cloud_cover if i.cloud_cover is not None else 101,
                                      i.gsd if i.gsd is not None else 10000,i.datetime,i.id))
    for item in ranked:
        if item.collection!="quickview-visual" or not item.geometry or item.gsd is None or item.cloud_cover is None:continue
        geom=shape(item.geometry)
        if not geom.is_valid or not geom.covers(aoi):continue
        day=item.datetime[:10]
        if day in by_day or item.outcome_id in seen_outcomes:continue
        by_day[day]=item;seen_outcomes.add(item.outcome_id)
    chronological=[by_day[d] for d in sorted(by_day)]
    if len(chronological)<=limit:return chronological
    selected=[int(v) for v in np.linspace(0,len(chronological)-1,limit).round()]
    return [chronological[i] for i in selected]+[i for j,i in enumerate(chronological) if j not in selected]


def fetch_harbor(client,directory,*,start,end,max_frames=10,max_cloud=5,max_gsd=.8,progress=None):
    """Retrieve at most 16 complete, locally screened Quickview-visual chips.

    Uses bounded COG windows; no order/tasking creation or unbounded transfers.
    """
    import rasterio
    from ..analytics.cloud import screen
    from rasterio.warp import transform_bounds
    from shapely.geometry import box
    folder=Path(directory)
    if (type(max_frames) is not int or not 3<=max_frames<=16 or type(max_gsd) not in (float,int)
        or not .3<=max_gsd<=1.5 or type(max_cloud) not in (float,int) or not 0<=max_cloud<=20):
        raise ImageryError("Invalid harbor archive filters.")
    a,b=timestamp(start),timestamp(end,end=True)
    if not 0<=(b-a).days<=730:raise ImageryError("Choose an archive interval of at most 730 days.")
    if progress:progress("Searching Long Beach Harbor Quickview-visual archive")
    items=client.search(start=start,end=end,bbox=LONG_BEACH_BBOX,collection="quickview-visual",
                        max_cloud=max_cloud,max_gsd=max_gsd,max_pages=20)
    candidates=select_captures([i for i in items if i.gsd is not None and i.gsd<=max_gsd
                                and i.cloud_cover is not None and i.cloud_cover<=max_cloud],LONG_BEACH_BBOX,max_frames)
    if len(candidates)<3:raise ImageryError("Fewer than three distinct clear, full-cover dates found; widen dates or adjust GSD/cloud filters.")
    successes=[];failures=[];aoi=box(*LONG_BEACH_BBOX)
    for j,item in enumerate(candidates[:min(24,max_frames*3)]):
        if len(successes)>=max_frames:break
        if progress:progress(f"Reading harbor capture {item.datetime[:10]} ({len(successes)}/{max_frames} accepted)")
        path=folder/f"harbor-{j:02}.tif"
        try:
            stats=client.download_chip(item.outcome_id,item.id,path,collection="quickview-visual",
                                       bounds=LONG_BEACH_BBOX,max_side=1536,max_bytes=32*1024**2)
            with rasterio.open(path) as src:
                delivered=box(*transform_bounds(src.crs,"EPSG:4326",*src.bounds))
                if (src.count<3 or any(t!="uint8" for t in src.dtypes[:3]) or delivered.intersection(aoi).area/aoi.area<.995
                    or src.width*src.height>1536**2):raise ImageryError("Incomplete or incompatible harbor chip.")
            qa=screen(path,max_cloud=3,max_center=10,min_valid=98)
            if qa["status"]!="clear":raise ImageryError("Failed local cloud or coverage screen.")
            successes.append(dict(path=path,capture=item.datetime,outcome=item.outcome_id,item_id=item.id,
                                  collection=item.collection,product_gsd=item.gsd,outcome_cloud_percent=item.cloud_cover,
                                  cloud_percent=qa["cloud"],valid_percent=qa["valid"],transfer_bytes=stats.received_bytes))
        except (APIError,ImageryError,rasterio.errors.RasterioError):
            path.unlink(missing_ok=True);failures.append(item.datetime[:10])
    if len(successes)<3:raise ImageryError("Could not retrieve three compatible harbor captures. Check archive delivery, date range and cloud filters.")
    successes.sort(key=lambda r:r["capture"])
    return successes,dict(candidates=len(candidates),downloaded=len(successes),failed_dates=failures,bbox=list(LONG_BEACH_BBOX))
