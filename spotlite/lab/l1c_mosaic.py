"""Run the full-strip processor in a private Lab workspace."""
import re
import shutil
from uuid import uuid4

from ..api.catalog import number
from ..errors import ImageryError
from ..imagery.visual import preview_rgb
from .store import write_json, digest
from .l1c_storage import free_bytes


def safe_folder(parent, name):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}", name):
        raise ImageryError("Invalid L1C workspace folder.")
    folder = parent / name
    if folder.is_symlink() or folder.resolve() != folder:
        raise ImageryError("L1C storage cannot contain symlinks.")
    folder.mkdir(exist_ok=True, mode=0o700)
    return folder


def _url(folder, name):
    return f"/api/l1c/files/{folder.name}/{name}"


def _layers(groups, sources, folder, *, demo):
    from ..imagery.advanced_mosaic import advanced_mosaic
    layers = [folder / f"strip-{i}.tif" for i in range(3)]
    overview = folder / "overview.tif"
    report = advanced_mosaic(groups, overview, max_side=1200, strip_previews=layers,
                             percentiles=None if demo else (2, 98))
    for path in [overview, *layers]:
        preview_rgb(path, 1200).save(path.with_suffix(".png"))
    return {**{k: report[k] for k in ("width", "height", "bounds", "crs")},
            "image": _url(folder, "overview.png"),
            "layers": [{"id": src["id"], "image": _url(folder, layer.with_suffix(".png").name)}
                       for src, layer in zip(sources, layers)]}


def demo_sources(store):
    ids = store.manifest.get("demos", {}).get("mosaic_temporal", [])
    if len(ids) != 3:
        raise ImageryError("Stage the three Quickview mosaic examples first.")
    sources = []
    for key in ids:
        store.fingerprint(key)
        item = store.get(key)
        if item.get("collection") != "quickview-visual":
            raise ImageryError("Rehearsal requires the Quickview examples.")
        sources.append({"id": key, "label": item["label"], "capture": item["capture"],
                        "frames": 1, "outcome": item.get("outcome")})
    return sources


def chip_sources(store, assets, candidates):
    """Bind 3 verified archive chips to the reviewed Quickview captures."""
    import rasterio
    by_id = {c["outcome_id"]: c for c in candidates if c.get("eligible")}
    sources = []
    for key in assets:
        item = store.get(key)
        oid = item.get("outcome")
        candidate = by_id.get(oid)
        if (not candidate or item.get("group") != "archive" or item.get("processor") != "bounded_remote_chip"
                or item.get("item_id") not in candidate.get("tile_ids", [])):
            raise ImageryError("Use a cached Quickview-visual window from each reviewed outcome.")
        identity = store.fingerprint(key)
        with rasterio.open(store.file(key), driver="GTiff") as ds:
            tags = ds.tags()
            if (tags.get("OUTCOME_ID") != oid or tags.get("ITEM_ID") != item["item_id"]
                    or tags.get("COLLECTION") != "quickview-visual" or ds.count not in (3, 4)
                    or ds.dtypes[0] != "uint8" or not ds.crs or not ds.crs.is_projected
                    or min(ds.shape) < 160 or ds.width*ds.height > 4_000_000):
                raise ImageryError("Expected georeferenced RGB Quickview windows of 160 px to 4 MP.")
        sources.append(dict(id=key, outcome=oid, frames=1, label="Quickview window",
                            capture=candidate["capture"], sha256=identity, item_id=item["item_id"]))
    if len(sources) != 3 or len({s["outcome"] for s in sources}) != 3:
        raise ImageryError("Choose three different Quickview outcomes.")
    return sorted(sources, key=lambda row: row["capture"])


def _register_chips(folder, store, sources, progress):
    """The middle date anchors both matches. Never accumulate pairwise shifts."""
    from ..analytics.registration import coregister, coregister_affine
    from ..errors import AnalyticsError
    ref = store.file(sources[1]["id"])
    groups, scores = [], []
    for i, src in enumerate(sources):
        output = folder / f"ortho-{i}-0.tif"
        path = store.file(src["id"])
        if store.fingerprint(src["id"]) != src["sha256"]:
            raise ImageryError("The cached Quickview window changed. Review the inputs again.")
        if i == 1:
            shutil.copyfile(ref, output)
            scores.append({"method": "anchor"})
        else:
            progress(f"Registering window {i+1} to the middle capture…")
            try:
                match = coregister_affine(ref, path, output, max_shift=48)
                values = dict(method="affine", matrix=match.matrix, rmse_pixels=match.rmse_pixels,
                              inliers=match.inliers)
            except AnalyticsError:
                match = coregister(ref, path, output, max_shift=40)
                values = dict(method="translation")
            scores.append(dict(**values, dx=match.dx, dy=match.dy, overlap=match.overlap,
                               before=match.correlation_before, after=match.correlation))
        groups.append([output])
    return groups, dict(input="Quickview-visual L1B windows", rpc=False, registration=scores,
                        ortho_sha256=[[digest(p)] for [p] in groups])


def prepare(workspace, sources, progress, *, store=None, strips=None, terrain=None, resolution=.8,
            register=False):
    from ..imagery.ortho import plan_grid, orthorectify
    if free_bytes(workspace.parent) < 64 * 1024**2:
        raise ImageryError("Free space in the L1C workspace before preparing a grid.")
    folder = safe_folder(workspace, uuid4().hex)
    try:
        if register:
            if free_bytes(workspace.parent) < 256 * 1024**2:
                raise ImageryError("Free 256 MiB in the L1C workspace for the Quickview test.")
            groups, settings = _register_chips(folder, store, sources, progress)
        elif store is not None:
            groups = [[store.file(src["id"])] for src in sources]
            settings = {"input": "Quickview-visual L1B windows", "rpc": False}
        else:
            frames = [f for group in strips for f in group]
            if len(frames) > 128:
                raise ImageryError("Too many anchor frames for this mosaic.")
            progress("Calculating a shared ground grid from the RPCs…")
            grid = plan_grid([f.analytic for f in frames], rpc_paths=[f.rpc for f in frames],
                             resolution=resolution, **terrain)
            # Include one transient mask/warp scratch file, all projected
            # 16-bit frames (including overlapping data), RGB and count outputs.
            import rasterio
            sizes = []
            for f in frames:
                with rasterio.open(f.analytic, driver="GTiff") as ds:
                    sizes.append(ds.width * ds.height * 8)
            estimate = max(sizes) + max(grid.width*grid.height*8, sum(sizes) * (.8/resolution)**2)
            if estimate * 1.2 + grid.width*grid.height*4 > free_bytes(workspace.parent):
                raise ImageryError("Insufficient free space for this grid. Try a coarser resolution.")
            groups = []
            done = 0
            for i, strip in enumerate(strips):
                group = []
                for j, f in enumerate(strip):
                    progress(f"Orthorectifying frame {done + 1} of {len(frames)}…")
                    output = folder / f"ortho-{i}-{j}.tif"
                    group.append(orthorectify(f.analytic, output, grid=grid, rpc_path=f.rpc,
                                              cloud_mask=f.cloud, band_order=f.band_order, **terrain))
                    done += 1
                groups.append(group)
            settings = {"ortho_sha256": [[digest(p) for p in group] for group in groups],
                        "input": "L1C", "rpc": True, "resolution_m": resolution,
                        "height_m": terrain.get("height_m"),
                        "ellipsoidal_dem": terrain["dem"].name if terrain.get("dem") else None,
                        "cloud_masked_frames": sum(f.cloud is not None for f in frames),
                        "anchor_frames": [[f.item_id for f in strip] for strip in strips]}
        progress("Balancing overlaps and preparing cutline previews…")
        preview = _layers(groups, sources, folder, demo=store is not None)
        if store is None:
            settings["output_pixels_bound"] = grid.width * grid.height
        return dict(grid=folder.name, preview=preview, preparation=settings, result=None)
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise


def cutlines_wgs84(cutlines, preview):
    """Translate normalized top-left preview edges through the shared projected grid."""
    from rasterio.warp import transform
    if not isinstance(cutlines, list) or len(cutlines) != 3:
        raise ImageryError("Supply one optional inclusion polygon per strip.")
    west, south, east, north = preview["bounds"]
    result = []
    for polygon in cutlines:
        if polygon is None:
            result.append(None)
            continue
        rings = polygon.get("coordinates") if isinstance(polygon, dict) else None
        if (not isinstance(rings, list) or len(rings) != 1 or polygon.get("type") != "Polygon"
                or not isinstance(rings[0], list) or not 4 <= len(rings[0]) <= 4097):
            raise ImageryError("Draw a single closed polygon with 3–4,096 vertices.")
        ring = rings[0]
        if ring[0] != ring[-1] or any(
                not isinstance(p, list) or len(p) != 2 or any(number(v, 0, 1) is None for v in p)
                for p in ring):
            raise ImageryError("Close each cutline inside the current preview.")
        x, y = transform(preview["crs"], "EPSG:4326",
                         [west + p[0] * (east - west) for p in ring],
                         [north - p[1] * (north - south) for p in ring])
        result.append({"type": "Polygon", "coordinates": [[[a, b] for a, b in zip(x, y)]]})
    return result


def render(workspace, state, store, options, progress):
    import rasterio
    from ..imagery.advanced_mosaic import advanced_mosaic
    preview = state["preview"]
    if not preview or options.get("preview") != preview["image"]:
        raise ImageryError("The preview has changed. Refresh the editor and review your cutlines.")
    sources = state["sources"]
    if state["mode"] == "demo":
        if sources != demo_sources(store):
            raise ImageryError("Reopen the current rehearsal before compositing.")
        groups = [[store.file(src["id"])] for src in sources]
    else:
        source_dir = safe_folder(workspace, state["grid"])
        groups = [[source_dir / f"ortho-{i}-{j}.tif" for j in range(s["frames"])]
                  for i, s in enumerate(sources)]
        if any(path.is_symlink() or not path.is_file() for group in groups for path in group):
            raise ImageryError("An orthorectified frame is missing. Prepare the strips again.")
        progress("Verifying projected source frames…")
        if [[digest(p) for p in group] for group in groups] != state["preparation"]["ortho_sha256"]:
            raise ImageryError("A projected frame changed. Prepare the strips again.")
    pixels = state["preparation"].get("output_pixels_bound", preview["width"] * preview["height"])
    if pixels * 5 + 32*1024**2 > free_bytes(workspace.parent):
        raise ImageryError("Free space in the L1C workspace before exporting.")
    settings = {k: options[k] for k in ("method", "feather_px", "balance", "gamma")}
    settings["percentiles"] = None if state["mode"] in ("demo","windows") else (2, 98)
    lines = cutlines_wgs84(options["cutlines"], preview)
    folder = safe_folder(workspace, uuid4().hex)
    try:
        output = folder / "mosaic.tif"
        report = advanced_mosaic(groups, output, support_path=folder / "support.tif", cutlines=lines,
                                 progress=lambda f: progress(f"Compositing strips · {f:.0%}"), **settings)
        with rasterio.open(output, driver="GTiff") as raster:
            if raster.count != 3 or raster.dtypes != ("uint8",)*3 or raster.crs is None:
                raise ImageryError("The export failed RGB GeoTIFF verification.")
        preview_rgb(output, 1200).save(folder / "mosaic.png")
        write_json(folder / "report.json", {"mode": state["mode"], "sources": sources,
                   "preparation": state["preparation"], "settings": settings,
                   "cutlines_wgs84": lines, "cutlines_normalized": options["cutlines"], "report": report})
        review = None
        if state["mode"] == "windows":
            from .l1c_review import write_review
            progress("Building the private before and after comparison…")
            write_review(folder, state, store, options, report)
            review = _url(folder, "review.html")
        return {"review": review, "image": _url(folder, "mosaic.png"), "download": _url(folder, "mosaic.tif"),
                "support": _url(folder, "support.tif"), "metadata": _url(folder, "report.json"),
                "report": report, "cutlines": options["cutlines"], "settings": settings}
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise
