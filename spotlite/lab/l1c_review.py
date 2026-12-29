"""Private, self-contained visual review of a three-date Quickview rehearsal."""
from base64 import b64encode
from datetime import datetime
from hashlib import sha256
import json
import math
from numbers import Real
import os
from pathlib import Path
import re
import tempfile

from ..errors import ImageryError
from ..imagery.grid import read_grid

_TEMPLATE = Path(__file__).with_name("static") / "l1c-review.html"
_QA = ("before", "after", "overlap", "dx", "dy", "inliers", "rmse_pixels")


def _jpeg(ds, ref):
    """Display only. Rebuilding from RGB samples strips geotags and original metadata."""
    import numpy as np
    from ..imagery.codecs import encode_image, resize

    rgb, valid = read_grid(ds, ref, bands=(1, 2, 3))
    rgb[:, ~valid] = np.array([10, 24, 25])[:, None]
    image = rgb.clip(0,255).astype("uint8").transpose(1,2,0)
    h,w=image.shape[:2]; scale=min(1,1280/max(w,h))
    if scale < 1:
        image=resize(image,(max(1,round(w*scale)),max(1,round(h*scale))),"area")
    return "data:image/jpeg;base64," + b64encode(encode_image(image,"JPEG",quality=87,optimize=True)).decode("ascii")


def _number(value):
    if isinstance(value, bool) or not isinstance(value, Real) or not math.isfinite(value):
        raise ImageryError("Review metrics must be finite numbers.")
    return value if type(value) in (int, float) else float(value)


def _outline(polygon):
    if polygon is None:
        return []
    ring = polygon["coordinates"][0]
    if (polygon["type"] != "Polygon" or len(polygon["coordinates"]) != 1
            or not 4 <= len(ring) <= 4097 or ring[0] != ring[-1]
            or any(len(p) != 2 or any(not 0 <= _number(v) <= 1 for v in p) for p in ring)):
        raise ImageryError("Review cutlines must be normalized to the preview grid.")
    return [[x, y] for x, y in ring]


def _on_grid(path, ref):
    import rasterio
    if path.is_symlink() or not path.is_file():
        raise ImageryError("Missing or unsafe review image.")
    with rasterio.open(path, driver="GTiff") as src:
        if (src.crs != ref.crs or src.shape != ref.shape
                or not src.transform.almost_equals(ref.transform)):
            raise ImageryError("Review images must share the reference grid.")
        return _jpeg(src, ref)


def _payload(folder, state, store, options, report):
    import rasterio
    from rasterio.warp import transform
    token = state["grid"]
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", token):
        raise ImageryError("Invalid registration grid.")
    grid = folder.parent / token
    if grid.is_symlink() or not grid.is_dir():
        raise ImageryError("Missing or unsafe registration grid.")
    sources = state["sources"]
    scores = state["preparation"]["registration"]
    lines = options["cutlines"]
    if not len(sources) == len(scores) == len(lines) == 3:
        raise ImageryError("Review requires three captures.")
    paths = []
    for source in sources:
        key = source["id"]
        if source.get("sha256") and store.fingerprint(key) != source["sha256"]:
            raise ImageryError("A source window changed after registration.")
        paths.append(store.file(key))
    frames = []
    with rasterio.open(paths[1], driver="GTiff") as ref:
        for i, (source, score, path) in enumerate(zip(sources, scores, paths)):
            method = score["method"]
            if method not in ("anchor", "affine", "translation") or (i == 1) != (method == "anchor"):
                raise ImageryError("The middle capture must be the registration reference.")
            with rasterio.open(path, driver="GTiff") as raw:
                before = _jpeg(raw, ref)
            aligned = _on_grid(grid / f"ortho-{i}-0.tif", ref)
            # Construct an allowlist. No source records, paths, transforms, WGS84
            # polygons, delivery references or arbitrary report fields are embedded.
            frames.append(dict(date=datetime.fromisoformat(source["capture"]).date().isoformat(),
                               qa={k: _number(score[k]) for k in _QA if score.get(k) is not None},
                               method=method, raw=before, aligned=None if i == 1 else aligned,
                               line=_outline(lines[i])))
        mosaic = _on_grid(folder / "mosaic.tif", ref)
        width, height = ref.width, ref.height
        # The same tool can review windows elsewhere. Only name the demo area
        # when the reference grid is nearby, without exporting its location.
        west, south, east, north = ref.bounds
        x, y = (west + east) / 2, (south + north) / 2
        lon, lat = transform(ref.crs, "EPSG:4326", [x], [y])
        title = ("Big Spring, Texas" if -101.65 <= lon[0] <= -101.35 and 32.05 <= lat[0] <= 32.35
                 else "Quickview capture review")
    method = options["method"]
    if method not in ("seam", "first", "median"):
        raise ImageryError("Unrecognized composite method.")
    return dict(title=title, frames=frames, mosaic=mosaic, width=width, height=height, method=method,
                feather=_number(report.get("rendered_feather_px", options["feather_px"])),
                balance=options["balance"] is True, gamma=_number(options["gamma"]),
                coverage=_number(report["coverage_fraction"]), overlap=_number(report["overlap_fraction"]))


def write_review(folder, state, store, options, report):
    """Atomically write an owner-readable offline review for window rehearsals only."""
    if state.get("mode") != "windows":
        return None
    folder = Path(folder)
    if folder.is_symlink() or not folder.is_dir():
        raise ImageryError("Missing or unsafe review folder.")
    data = _payload(folder, state, store, options, report)
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False)
    payload = payload.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    template = _TEMPLATE.read_text(encoding="utf-8")
    script = template.split("<script>", 1)[1].split("</script>", 1)[0]
    signature = b64encode(sha256(script.encode("utf-8")).digest()).decode("ascii")
    html = template.replace("__SCRIPT_DIGEST__", signature).replace("__REVIEW_TITLE__", data["title"])
    html = html.replace("__REVIEW_DATA__", payload)
    dest = folder / "review.html"
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(dir=folder, mode="w", encoding="utf-8", delete=False) as f:
            tmp = Path(f.name)
            os.fchmod(f.fileno(), 0o600)
            f.write(html)
        os.replace(tmp, dest)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)
    return dest
