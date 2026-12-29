"""Windowed RGB mosaics of aligned, orthorectified Satellogic strips.

The optional geospatial dependencies are loaded only by this module. Input
frames from a single capture share one mask, one colour fit and one vote.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from math import ceil, isfinite, sqrt
from os import PathLike

import numpy as np
import rasterio
from rasterio.features import geometry_mask
from rasterio.transform import Affine, from_origin
from rasterio.warp import transform_geom
from rasterio.windows import Window
from scipy import ndimage
from shapely.geometry import shape

from ..errors import ImageryError
from .io import atomic_tiff, bound_pixels, local_tiff, output_tiff


_TILE = 512
_MAX_PIXELS = 1_600_000_000
_MAX_SIDE = 100_000
_MODEL_CELLS = 4_320_000  # across all strips, e.g. 3 × 1200 × 1200
_SEAM_SIDE = 320
_MAX_PAIRS = 65_536
_MIN_PAIRS = 32


@dataclass(frozen=True)
class _Grid:
    width: int
    height: int
    transform: Affine
    crs: rasterio.crs.CRS

    def reduced(self, max_side):
        if max_side is None or max(self.width, self.height) <= max_side:
            return self
        scale = max_side / max(self.width, self.height)
        w, h = max(1, round(self.width * scale)), max(1, round(self.height * scale))
        t = self.transform
        return _Grid(w, h, from_origin(t.c, t.f, t.a * self.width / w, -t.e * self.height / h), self.crs)

    def profile(self, count):
        return dict(driver="GTiff", width=self.width, height=self.height, crs=self.crs,
                    transform=self.transform, count=count, dtype="uint8", tiled=True,
                    blockxsize=256, blockysize=256, compress="deflate", BIGTIFF="IF_SAFER")


@dataclass(frozen=True)
class _Frame:
    src: rasterio.io.DatasetReader
    x: int
    y: int


def _open_inputs(stack, sources):
    groups = [[s] if isinstance(s, (str, PathLike)) else list(s) for s in sources]
    if not 1 <= len(groups) <= 8 or not all(groups) or sum(map(len, groups)) > 128:
        raise ImageryError("Supply 1–8 nonempty strips and up to 128 frames in total.")
    paths = [[local_tiff(p) for p in group] for group in groups]
    if len({p for group in paths for p in group}) != sum(map(len, paths)):
        raise ImageryError("Include each orthorectified frame only once.")
    inputs = [[stack.enter_context(rasterio.open(p, driver="GTiff")) for p in group] for group in paths]
    rasters = [r for group in inputs for r in group]
    ref = rasters[0]
    for src in rasters:
        if (not ref.crs or not ref.crs.is_projected or src.crs != ref.crs
                or src.transform.b or src.transform.d or src.transform.a <= 0 or src.transform.e >= 0
                or not np.isfinite(src.transform).all()
                or not np.allclose(src.res, ref.res, rtol=1e-10, atol=1e-10)):
            raise ImageryError("Orthorectify all frames onto a common north-up projected grid first.")
        if (not 3 <= src.count <= 16 or any(np.dtype(t).kind not in "uif" for t in src.dtypes[:3])
                or not np.isfinite((*src.scales[:3], *src.offsets[:3])).all()):
            raise ImageryError("Expected aligned rasters with real RGB samples in the first three bands.")
        # GDAL must decode an entire compressed block even for a one-pixel request.
        if max(h * w for h, w in src.block_shapes) * sum(np.dtype(t).itemsize for t in src.dtypes) > 64 << 20:
            raise ImageryError("Input blocks are too large. Retile the orthorectified frames first.")
    west = min(r.bounds.left for r in rasters)
    north = max(r.bounds.top for r in rasters)
    dx, dy = ref.res

    def frame(src):
        x, y = (src.bounds.left - west) / dx, (north - src.bounds.top) / dy
        if not isfinite(x) or not isfinite(y) or max(abs(x - round(x)), abs(y - round(y))) > 1e-5:
            raise ImageryError("Frame origins must be pixel-aligned. Use a shared orthorectification grid.")
        return _Frame(src, round(x), round(y))

    strips = [[frame(r) for r in group] for group in inputs]
    width = max(f.x + f.src.width for group in strips for f in group)
    height = max(f.y + f.src.height for group in strips for f in group)
    if max(width, height) > _MAX_SIDE:
        raise ImageryError("Mosaic extent exceeds the grid limit. Check that the strips overlap.")
    bound_pixels(width, height, _MAX_PIXELS)
    return _Grid(width, height, from_origin(west, north, dx, dy), ref.crs), strips


def _project_cutline(geometry, crs):
    """Validate WGS84 geometry before passing any data to GDAL/GEOS."""
    if geometry is None:
        return None
    try:
        if geometry.get("type") == "Feature":
            geometry = geometry["geometry"]
        kind = geometry["type"]
        if kind not in {"Polygon", "MultiPolygon"}:
            raise ValueError
        coords = geometry["coordinates"]
        remaining = 8192
        for polygon in [coords] if kind == "Polygon" else coords:
            for ring in polygon:
                remaining -= len(ring)
                if remaining < 0 or len(ring) < 4 or ring[0] != ring[-1]:
                    raise ValueError
                for lon, lat in ring:
                    if (type(lon) not in (int, float) or type(lat) not in (int, float)
                            or not -180 <= lon <= 180 or not -90 <= lat <= 90):
                        raise ValueError
        simple = dict(type=kind, coordinates=coords)
        geom = shape(simple)
        if geom.is_empty or not geom.is_valid or geom.bounds[2] - geom.bounds[0] > 180:
            raise ValueError
        projected = transform_geom("EPSG:4326", crs, simple)
        check = shape(projected)
        if check.is_empty or not check.is_valid or not np.isfinite(check.bounds).all():
            raise ValueError
        return projected
    except Exception:
        raise ImageryError("Cutlines must be valid closed WGS84 Polygon or MultiPolygon geometries "
                           "with at most 8192 coordinates per strip.") from None


def _read(strips, native, grid, win):
    """Read common pixel centres. An earlier valid frame wins within a strip."""
    rgb = np.zeros((len(strips), 3, win.height, win.width), dtype="float32")
    valid = np.zeros((len(strips), win.height, win.width), dtype=bool)
    sx, sy = native.width / grid.width, native.height / grid.height
    for i, group in enumerate(strips):
        for frame in group:
            src = frame.src
            # At reduced resolution, the first/last sample's footprint can
            # extend past a frame. Only include centres within that frame.
            left = max(win.col_off, ceil(frame.x / sx - .5))
            top = max(win.row_off, ceil(frame.y / sy - .5))
            right = min(win.col_off + win.width, ceil((frame.x + src.width) / sx - .5))
            bottom = min(win.row_off + win.height, ceil((frame.y + src.height) / sy - .5))
            if left >= right or top >= bottom:
                continue
            rows = slice(top - win.row_off, bottom - win.row_off)
            cols = slice(left - win.col_off, right - win.col_off)
            seen = valid[i, rows, cols]
            if seen.all():
                continue
            h, w = seen.shape
            window = Window(left * sx - frame.x, top * sy - frame.y, w * sx, h * sy)
            raw = src.read((1, 2, 3), window=window, out_shape=(3, h, w),
                           out_dtype="float32", masked=True, boundless=grid != native)
            data = raw.data
            data *= np.asarray(src.scales[:3], "float32")[:, None, None]
            data += np.asarray(src.offsets[:3], "float32")[:, None, None]
            fresh = ~seen & ~np.ma.getmaskarray(raw).any(axis=0) & np.isfinite(data).all(axis=0)
            np.copyto(rgb[i, :, rows, cols], data, where=fresh[None])
            seen |= fresh
    return rgb, valid


def _clip(valid, cutlines, grid, win):
    t = grid.transform
    transform = from_origin(t.c + t.a * win.col_off, t.f + t.e * win.row_off, t.a, -t.e)
    for mask, poly in zip(valid, cutlines):
        if poly is not None and mask.any():
            mask &= geometry_mask([poly], mask.shape, transform, invert=True)


def _fit_pair(a, b):
    """Estimate a ≈ gain × b + offset using the same inliers across RGB."""
    keep = np.ones(len(a), dtype=bool)
    for _ in range(4):
        # A quantile ratio is less sensitive to subpixel misregistration than
        # least squares. Fall back to median shifts on uncorrelated/flat bands.
        al, am, ah = np.percentile(a[keep], [15, 50, 85], axis=0)
        bl, bm, bh = np.percentile(b[keep], [15, 50, 85], axis=0)
        spread = np.maximum(ah - al, 1e-6)
        gain = np.clip(spread / np.maximum(bh - bl, 1e-6), .5, 2.)
        x = np.clip((a[keep] - am) / spread, -2, 2)
        y = np.clip((b[keep] - bm) / np.maximum(bh - bl, 1e-6), -2, 2)
        coherence = (x * y).sum(0) / np.maximum(np.linalg.norm(x, axis=0) * np.linalg.norm(y, axis=0), 1e-9)
        gain[coherence < .4] = 1
        delta = a - b * gain
        shift = np.median(delta[keep], axis=0)
        residual = np.abs(delta - shift)
        mad = np.median(residual[keep], axis=0)
        good = keep & (residual <= np.maximum(mad * 4.45, spread * .02)).all(axis=1)
        if good.sum() < max(_MIN_PAIRS, len(a) // 2) or np.array_equal(keep, good):
            break
        keep = good
    return gain, np.median(a[keep], axis=0), np.median(b[keep], axis=0), int(keep.sum())


def _balance(rgb, valid, enabled):
    """Solve relative gains and offsets jointly, anchoring each connected group."""
    n = len(valid)
    gains, offsets = np.ones((n, 3)), np.zeros((n, 3))
    edges, warnings = [], []
    if enabled:
        for j in range(1, n):
            for i in range(j):
                ids = np.flatnonzero(valid[i] & valid[j])
                if len(ids) < _MIN_PAIRS:
                    continue
                if len(ids) > _MAX_PAIRS:
                    ids = ids[np.linspace(0, len(ids) - 1, _MAX_PAIRS, dtype=int)]
                a, b = (rgb[k].reshape(3, -1)[:, ids].T.astype("float64") for k in (i, j))
                edges.append((i, j, *_fit_pair(a, b)))
    # A connected path through a third strip can transfer colour when the
    # first and last strips never overlap directly. Each component has one
    # anchor, so disconnected imagery keeps its own natural radiometry.
    roots = list(range(n))
    for i, j, *_ in edges:
        lo, hi = sorted((roots[i], roots[j]))
        roots = [lo if root == hi else root for root in roots]
    if enabled and len(set(roots)) > 1:
        warnings.append("Insufficient valid overlap to match all strips. Disconnected groups have separate anchors.")
    if edges:
        variables = [i for i in range(n) if roots[i] != i]
        incidence = np.zeros((len(edges), n))
        for row, (i, j, *_) in enumerate(edges):
            incidence[row, i], incidence[row, j] = -1, 1
        weights = np.sqrt([e[-1] for e in edges])[:, None]

        def solve(target):
            return np.linalg.lstsq(weights * incidence[:, variables], weights * target, rcond=None)[0]

        gains[variables] = np.clip(np.exp(solve(np.log([edge[2] for edge in edges]))), .25, 4)
        offsets[variables] = solve([gains[i] * a - gains[j] * b for i, j, _, a, b, _ in edges])
    report = [dict(strip=i + 1, anchor=roots[i] + 1, gain=gains[i].tolist(), offset=offsets[i].tolist(),
                   matches=[dict(strip=(j if i == k else k) + 1, inliers=count)
                            for k, j, *_, count in edges if i in (k, j)]) for i in range(n)]
    return gains.astype("float32"), offsets.astype("float32"), report, warnings


def _correct(rgb, gains, offsets):
    rgb *= gains[:, :, None, None]
    rgb += offsets[:, :, None, None]


def _stretch(rgb, valid, percentiles):
    limits = np.array([[0., 255.]] * 3)
    if percentiles is not None:
        for c in range(3):
            pixels = rgb[:, c][valid]
            lo, hi = np.percentile(pixels, percentiles)
            if hi <= lo:
                lo, hi = pixels.min(), pixels.max()
            if np.float32(hi) > np.float32(lo):
                limits[c] = lo, hi
    return limits.astype("float32")


def _display(rgb, limits, gamma):
    low, high = limits.T
    stretched = (rgb - low[:, None, None]) / (high - low)[:, None, None]
    np.clip(stretched, 0, 1, out=stretched)
    if gamma != 1:
        np.power(stretched, 1 / gamma, out=stretched)
    return np.rint(stretched * 255).astype("uint8")


def _distance(mask):
    return ndimage.distance_transform_edt(np.pad(mask, 1))[1:-1, 1:-1].astype("float32")


def _graph_cut(old, new, previous, candidate):
    """Select incoming pixels by a binary minimum cut on the common footprint."""
    from scipy.sparse import csr_matrix
    from scipy.sparse.csgraph import breadth_first_order, maximum_flow

    common = old & new
    choose = new & ~old
    count = int(common.sum())
    if not count or np.array_equal(old, new):
        return choose

    # Source represents the existing mosaic and sink the new strip. Favour
    # each image's interior. Pixels adjacent to an exclusive region have
    # a strong preference for continuity with that source.
    a, b = _distance(old), _distance(new)
    preference = np.rint(10 * (a - b) / np.maximum(a + b, 1)).astype("int32")
    preference += 4096 * ndimage.binary_dilation(old & ~new)
    preference -= 4096 * ndimage.binary_dilation(choose)
    p = preference[common]
    source, sink = count, count + 1
    cells = np.arange(count, dtype="int32")
    rows = [np.full_like(cells, source), cells]
    cols = [cells, np.full_like(cells, sink)]
    weights = [np.maximum(p, 0), np.maximum(-p, 0)]

    # Splitting neighbours in high-disagreement regions (e.g. changed
    # buildings, moving vessels) costs more than crossing a quiet area.
    mismatch = np.abs(previous - candidate).mean(axis=0)
    cost = np.rint(8 + 2 * mismatch[common]).astype("int32")
    index = np.full(common.shape, -1, dtype="int32")
    index[common] = cells
    for left, right in [(index[:, :-1], index[:, 1:]), (index[:-1], index[1:])]:
        inside = (left >= 0) & (right >= 0)
        u, v = left[inside], right[inside]
        edge = cost[u] + cost[v]
        rows.extend((u, v))
        cols.extend((v, u))
        weights.extend((edge, edge))
    graph = csr_matrix((np.concatenate(weights), (np.concatenate(rows), np.concatenate(cols))),
                       shape=(count + 2, count + 2))
    graph.eliminate_zeros()
    residual = graph - maximum_flow(graph, source, sink).flow
    residual.eliminate_zeros()
    reachable = np.zeros(count + 2, dtype=bool)
    reachable[breadth_first_order(residual, source, return_predecessors=False)] = True
    choose[common] = ~reachable[:count]
    return choose


def _plan_seams(rgb, valid, limits):
    """Bound the flow graph and interpolate signed ownership at render time."""
    _, h, w = valid.shape
    scale = min(1., _SEAM_SIDE / max(h, w))

    def centres(length):
        n = max(1, round(length * scale))
        return ((np.arange(n) + .5) * length / n).astype(int)

    y, x = centres(h)[:, None], centres(w)
    labels = np.full((len(y), len(x)), -1, dtype="int8")
    previous = np.zeros((3, *labels.shape), dtype="float32")
    for i in range(len(valid)):
        incoming = _display(rgb[i][:, y, x], limits, 1).astype("float32")
        use = _graph_cut(labels >= 0, valid[i, y, x], previous, incoming)
        labels[use] = i
        previous[:, use] = incoming[:, use]
    # Distance to the nearest owned pixel must ignore the outside of the
    # graph. Counting that edge as an owner would pull seams towards it.
    return [_distance(labels == i) - ndimage.distance_transform_edt(labels != i).astype("float32")
            if (labels == i).any() else None for i in range(len(valid))]


def _owners(valid, support, seams, grid, win):
    owner = np.argmax(valid, axis=0).astype("int8")
    owner[support == 0] = -1
    if seams is not None and (support > 1).any():
        best = np.full(owner.shape, -np.inf, "float32")
        coords = None
        for i, field in enumerate(seams):
            if field is None or not valid[i].any():
                continue
            if coords is None:
                coords = np.empty((2, *owner.shape))
                y = np.arange(win.height)[:, None] + win.row_off + .5
                x = np.arange(win.width) + win.col_off + .5
                coords[0] = y * field.shape[0] / grid.height - .5
                coords[1] = x * field.shape[1] / grid.width - .5
            score = ndimage.map_coordinates(field, coords, order=1, mode="nearest")
            use = valid[i] & (score > best)
            owner[use], best[use] = i, score[use]
    return owner


def _composite(rgb, valid, support, method, seams, feather, grid, win):
    if method == "median":
        # Sorting invalid samples last avoids large masked-array temporaries
        # and all-NaN slices. A median of two averages the central values.
        count = np.maximum(support, 1)
        result = np.zeros_like(rgb[0])
        for channel in range(3):
            values = np.sort(np.where(valid, rgb[:, channel], np.inf), axis=0)
            lo = np.take_along_axis(values, ((count - 1) // 2)[None], axis=0)[0]
            hi = np.take_along_axis(values, (count // 2)[None], axis=0)[0]
            result[channel] = np.where(support, (lo + hi) / 2, 0)
        return result, None

    owner = _owners(valid, support, seams, grid, win)
    result = np.zeros_like(rgb[0])
    total = np.zeros_like(support, dtype="float32")
    blend = feather and (support > 1).any() and np.ptp(owner[owner >= 0]) > 0
    for i, mask in enumerate(valid):
        owned = owner == i
        if not owned.any():
            continue
        if not blend:
            np.copyto(result, rgb[i], where=owned[None])
            continue
        # The window halo is at least the radius, guaranteeing identical
        # weights at block boundaries. Taper on the valid side of cutlines.
        distance = ndimage.distance_transform_edt(~owned).astype("float32")
        weight = np.maximum(0, 1 - distance / (feather + 1))
        weight *= np.minimum(_distance(mask) / feather, 1)
        result += rgb[i] * weight[None]
        total += weight
    if blend:
        np.divide(result, total[None], out=result, where=total[None] > 0)
    return result, owner


@contextmanager
def _products(grid, paths):
    """Remove already published siblings if a later atomic publish fails."""
    published = []

    @contextmanager
    def product(path, bands):
        profile = grid.profile(bands)
        if bands == 3:
            profile.update(photometric="RGB")
        with atomic_tiff(path, profile) as out:
            yield out
        published.append(path)

    try:
        with ExitStack() as stack:
            yield [stack.enter_context(product(path, 1 if i == 1 else 3)) if path else None
                   for i, path in enumerate(paths)]
    except BaseException:
        for path in published:
            path.unlink(missing_ok=True)
        raise


def _windows(grid, halo):
    for y in range(0, grid.height, _TILE):
        for x in range(0, grid.width, _TILE):
            w, h = min(_TILE, grid.width - x), min(_TILE, grid.height - y)
            left, top = max(0, x - halo), max(0, y - halo)
            right, bottom = min(grid.width, x + w + halo), min(grid.height, y + h + halo)
            yield (Window(x, y, w, h), Window(left, top, right - left, bottom - top),
                   slice(y - top, y - top + h), slice(x - left, x - left + w))


def _write_rgb(out, data, valid, limits, gamma, window):
    pixels = _display(data, limits, gamma)
    pixels[:, ~valid] = 0
    out.write(pixels, window=window)
    out.write_mask(valid.astype("uint8") * 255, window=window)


def advanced_mosaic(sources, destination, *, support_path=None, cutlines=None, method="seam",
                    feather_px=32, balance=True, percentiles=(2, 98), gamma=1.0, progress=None,
                    max_side=None, strip_previews=None):
    """Write a display RGB GeoTIFF and return JSON-compatible diagnostics.

    Supply one orthorectified path per strip, or group multiple paths from a
    capture in a list. The first three bands must be RGB. Use the source
    masks for cloud/haze exclusion. Optional WGS84 Polygon/MultiPolygon
    cutlines retain pixels inside each geometry, with None for an uncut strip.

    'seam' chooses an overview graph cut, 'first' uses strip priority and
    'median' computes the valid per-channel median without feathering.
    Feather radius is in native pixels. Set percentiles=None for a direct
    0–255 display range. max_side requests a reduced preview and enables an
    optional parallel list of uncut RGB strip outputs. progress receives
    fractions in [0, 1]. All outputs must use distinct new local TIFF paths.
    """
    if method not in ("seam", "first", "median") or type(balance) is not bool:
        raise ImageryError("Choose seam, first or median compositing and a Boolean balance option.")
    if (type(feather_px) is not int or not 0 <= feather_px <= 256
            or type(gamma) not in (int, float) or not .1 <= gamma <= 5):
        raise ImageryError("Use an integer feather radius from 0 to 256 pixels and gamma from 0.1 to 5.")
    if percentiles is not None and (
            not isinstance(percentiles, (list, tuple)) or len(percentiles) != 2
            or any(type(value) not in (int, float) for value in percentiles)
            or not 0 <= percentiles[0] < percentiles[1] <= 100):
        raise ImageryError("Select two increasing stretch percentiles from 0 to 100.")
    if max_side is not None and (type(max_side) is not int or not 1 <= max_side <= 2048):
        raise ImageryError("Preview side must be an integer from 1 to 2048 pixels.")
    if progress is not None:
        progress(0.)
    with rasterio.Env(GDAL_CACHEMAX=64 << 20, GDAL_PAM_ENABLED="NO"), ExitStack() as stack:
        native, strips = _open_inputs(stack, sources)
        n = len(strips)
        if strip_previews is not None and (max_side is None or len(strip_previews) != n):
            raise ImageryError("Use max_side and one preview path per strip.")
        paths = [output_tiff(destination), output_tiff(support_path) if support_path is not None else None]
        paths.extend(output_tiff(path) for path in (strip_previews or []))
        if len(set(paths)) != len(paths):
            raise ImageryError("Use distinct TIFF output paths.")
        if cutlines is not None and (not isinstance(cutlines, (list, tuple)) or len(cutlines) != n):
            raise ImageryError("Supply one cutline geometry or None per strip.")
        cuts = [_project_cutline(poly, native.crs) for poly in cutlines] if cutlines else [None] * n
        grid = native.reduced(max_side)
        model = native.reduced(min(1200, int(sqrt(_MODEL_CELLS / n))))
        whole = Window(0, 0, model.width, model.height)
        samples, uncut = _read(strips, native, model, whole)
        valid = uncut.copy()
        _clip(valid, cuts, model, whole)
        if not valid.any() and grid == model:
            raise ImageryError("No valid mosaic samples. Check masks, footprints and cutlines.")
        gains, offsets, fits, warnings = _balance(samples, valid, balance)
        _correct(samples, gains, offsets)
        if valid.any():
            limits = _stretch(samples, valid, percentiles)
        else:
            # A narrow cutline or sparse validity mask can fall between
            # overview centres. The output pass checks native coverage.
            warnings.append("No valid overlap-model samples. Using priority and an uncut display range.")
            limits = _stretch(samples, uncut, percentiles if uncut.any() else None)
        seams = _plan_seams(samples, valid, limits) if method == "seam" and n > 1 else None
        del valid
        if grid != model:
            del samples, uncut
        if progress is not None:
            progress(.2)

        feather = (round(feather_px * max(grid.width, grid.height) / max(native.width, native.height))
                   if method != "median" and n > 1 else 0)
        counts = np.zeros(n + 1, dtype="int64")
        available = np.zeros(n, dtype="int64")
        selected = np.zeros(n, dtype="int64")
        total = grid.width * grid.height
        with _products(grid, paths) as (out, support_out, *previews):
            out.update_tags(PROCESSOR="advanced_mosaic", METHOD=method, STRIPS=n, BALANCE=str(balance),
                            STRETCH=str(limits.tolist()), GAMMA=gamma, FEATHER_PX=feather, QUANTITATIVE="false")
            if support_out:
                support_out.update_tags(PROCESSOR="observation_count", OBSERVATIONS=n, UNIT="distinct_strips")
            for i, preview in enumerate(previews):
                preview.update_tags(PROCESSOR="uncut_strip_preview", STRIP=i + 1, QUANTITATIVE="false")
            for target, win, rows, cols in _windows(grid, feather):
                if grid == model:
                    ys, xs = win.toslices()
                    rgb = samples[:, :, ys, xs]
                    valid = uncut[:, ys, xs].copy()
                else:
                    rgb, valid = _read(strips, native, grid, win)
                    _correct(rgb, gains, offsets)
                for i, preview in enumerate(previews):
                    _write_rgb(preview, rgb[i, :, rows, cols], valid[i, rows, cols], limits, gamma, target)
                _clip(valid, cuts, grid, win)
                support = valid.sum(axis=0, dtype="uint8")
                result, owner = _composite(rgb, valid, support, method, seams, feather, grid, win)
                block = support[rows, cols]
                counts += np.bincount(block.ravel(), minlength=n + 1)
                available += np.count_nonzero(valid[:, rows, cols], axis=(1, 2))
                if owner is not None:
                    selected += np.bincount(owner[rows, cols].ravel() + 1, minlength=n + 1)[1:]
                _write_rgb(out, result[:, rows, cols], block > 0, limits, gamma, target)
                if support_out:
                    support_out.write(block, 1, window=target)
                if progress is not None:
                    progress(.2 + .8 * (int(counts.sum()) / total))
            covered, overlap = int(counts[1:].sum()), int(counts[2:].sum())
            if not covered:
                raise ImageryError("No pixels remain after masks and cutlines.")

        for i in range(n):
            if not available[i]:
                warnings.append(f"Strip {i + 1} has no valid pixels after masks and cutlines.")
            elif method != "median" and not selected[i]:
                warnings.append(f"Strip {i + 1} is fully covered by other selected strips.")
        return dict(width=grid.width, height=grid.height, crs=grid.crs.to_string(),
                    transform=list(grid.transform)[:6],
                    bounds=list(rasterio.transform.array_bounds(grid.height, grid.width, grid.transform)),
                    sources=n, frames=list(map(len, strips)), covered_pixels=covered, overlap_pixels=overlap,
                    coverage_fraction=covered / total, overlap_fraction=overlap / total,
                    valid_pixels_by_strip=available.tolist(),
                    selected_pixels_by_strip=selected.tolist() if method != "median" else None,
                    support_histogram=counts.tolist(), method=method, balance=fits, balance_enabled=balance,
                    stretch=limits.tolist(), gamma=gamma, feather_px=feather_px, rendered_feather_px=feather,
                    preview=max_side is not None, warnings=warnings)
