# SPDX-License-Identifier: MIT
"""Local cloud screen for PadPulse display RGB, independent of strip metadata.

The visible-band whiteness measure follows Zhu & Woodcock (2012), eq. 2,
doi:10.1016/j.rse.2011.10.028. Texture tests and thresholds are specific to
these rendered chips. Adapted from PadPulse for Spotlite; display RGB, not a physical cloud product.
"""

VERSION = "rgb-3"
MAX_CLOUD = 20
MAX_CENTER = 60
MIN_VALID = 80


def _mask(rgba, valid):
    """Classify 10 px blocks, masking out missing pixels in every calculation."""
    import numpy as np

    side = len(rgba) // 10

    def blocks(values):
        return values.reshape(side, 10, side, 10).sum(axis=(1, 3), dtype=np.float32)

    counts = blocks(valid)
    weight = np.maximum(counts, 1)
    r, g, b = (blocks(channel * valid) / weight for channel in np.moveaxis(rgba[:, :, :3], 2, 0))
    mean = (r + g + b) / 3
    white = (abs(r - mean) + abs(g - mean) + abs(b - mean)) / np.maximum(mean, 1)

    # A pale, graded pad often has visible tracks, edges and surface texture.
    # Measure two-pixel brightness differences in both directions. Ignore
    # transitions into missing data, which would create artificial edges.
    light = (rgba[:, :, 0].astype(np.float32) + rgba[:, :, 1] + rgba[:, :, 2]) / 3
    dx = abs(light[:, 2:] - light[:, :-2]) * (valid[:, 2:] & valid[:, :-2])
    dy = abs(light[2:, :] - light[:-2, :]) * (valid[2:, :] & valid[:-2, :])
    grad = (np.pad(dx, ((0, 0), (1, 1)), mode="edge")
            + np.pad(dy, ((1, 1), (0, 0)), mode="edge")) / 2
    texture = blocks(np.minimum(grad, 12) * valid) / weight

    # In low-detail scenes, allow a colour cast from display processing.
    # Cap isolated edge contributions to keep small seams from dominating.
    soft = (np.average(np.minimum(texture, 6), weights=counts) < 2.0
            and np.average(white, weights=counts) < 0.36)
    cloud = (mean > 112) & (texture < 2.8) & (white < (0.36 if soft else 0.11))
    # A patch of smooth grey haze can still hide part of a detailed scene.
    cloud |= (mean > 130) & (mean < 180) & (white < 0.19) & (texture < 2.0)
    return cloud.repeat(10, 0).repeat(10, 1) & valid


def assess_rgb(rgb, valid=None, *, max_cloud=20, max_center=60, min_valid=80):
    """Return a screening heuristic for a square/nonsquare uint8 RGB chip.
    Resampled to a 300×300 grid for the original calibrated texture heuristic.
    """
    import numpy as np
    from ..imagery.codecs import box_rgba
    arr = np.asarray(rgb)
    if arr.ndim != 3 or arr.shape[2] != 3 or arr.dtype != np.uint8 or min(arr.shape[:2]) < 10:
        raise ValueError("Provide a uint8 H×W×3 RGB array.")
    if arr.shape[0]*arr.shape[1] > 25_000_000:
        raise ValueError("Chip exceeds screening pixel budget.")
    if any(not 0 <= x <= 100 for x in (max_cloud, max_center, min_valid)):
        raise ValueError("Thresholds must be percentages.")
    valid = np.ones(arr.shape[:2], bool) if valid is None else np.asarray(valid, bool)
    if valid.shape != arr.shape[:2]:
        raise ValueError("Validity mask does not match chip.")
    rgba = np.dstack((arr, valid.astype("uint8")*255))
    scaled = box_rgba(rgba,(300,300))
    valid = scaled[:,:,3] >= 128
    coverage = float(valid.mean()*100)
    if coverage < min_valid or not valid[150,150] or not valid.any() or not np.any(scaled[:,:,:3],where=valid[:,:,None]):
        return dict(status="unknown", version=VERSION, valid=coverage, cloud=None, center=None)
    mask = _mask(scaled, valid)
    mid = slice(100,200)
    center_valid = valid[mid,mid].sum()
    cloud = float(100*mask.sum()/valid.sum())
    center = float(100*mask[mid,mid].sum()/center_valid)
    return dict(status="cloud" if cloud > max_cloud or center > max_center else "clear",
                version=VERSION, valid=coverage, cloud=cloud, center=center)


def screen(source, *, bands=(1,2,3), **thresholds):
    import rasterio
    from rasterio.enums import Resampling
    from ..imagery.io import local_tiff
    with rasterio.open(local_tiff(source)) as src:
        if len(bands) != 3 or len(set(bands)) != 3 or any(type(b) is not int or not 1 <= b <= src.count for b in bands):
            raise ValueError("Select three distinct RGB bands.")
        if any(src.dtypes[b-1] != "uint8" for b in bands):
            raise ValueError("Screen requires 8-bit display RGB.")
        rgb = src.read(bands, out_shape=(3,300,300), resampling=Resampling.average).transpose(1,2,0)
        valid = src.dataset_mask(out_shape=(300,300), resampling=Resampling.nearest)>0
    return assess_rgb(rgb, valid, **thresholds)
