"""Bounded display-only RGB/RGBA codecs; no Pillow runtime dependency.

Arrays are always uint8 RGB(A), never OpenCV's native BGR(A). Only PNG
is accepted as input by the staging/preview reader. No original metadata is
copied into freshly encoded PNG, JPEG, or GIF displays.
"""
from pathlib import Path
import struct

import numpy as np

from ..errors import ImageryError

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
MAX_PNG_BYTES = 24 * 1024**2
MAX_DISPLAY_PIXELS = 40_000_000


def _native(pixels):
    a = np.asarray(pixels)
    if a.dtype != np.uint8 or a.ndim != 3 or a.shape[2] not in (3, 4) or not a.size:
        raise ImageryError("Expected an 8-bit RGB or RGBA display array.")
    if a.shape[0] * a.shape[1] > MAX_DISPLAY_PIXELS:
        raise ImageryError("Display exceeds pixel budget.")
    return np.ascontiguousarray(a[:, :, [2, 1, 0, 3] if a.shape[2] == 4 else [2, 1, 0]])


def read_png_rgba(path, *, max_pixels=4_000_000):
    """Check PNG header, byte/pixel limits and dimensions before native decode."""
    import cv2
    with Path(path).open("rb") as handle:
        raw = handle.read(MAX_PNG_BYTES + 1)
    if (len(raw) > MAX_PNG_BYTES or len(raw) < 33 or raw[:8] != PNG_SIGNATURE
            or raw[8:16] != b"\x00\x00\x00\rIHDR"):
        raise ImageryError("Expected a bounded PNG image.")
    w, h, depth = struct.unpack(">IIB", raw[16:25])
    if not w or not h or w * h > max_pixels or depth > 8:
        raise ImageryError("PNG exceeds pixel budget or is not an 8-bit display image.")
    try:
        image = cv2.imdecode(np.frombuffer(raw, dtype=np.uint8), cv2.IMREAD_UNCHANGED)
    except cv2.error as exc:
        raise ImageryError("PNG decode failed.") from exc
    if image is None or image.dtype != np.uint8 or image.shape[:2] != (h, w):
        raise ImageryError("PNG decode failed or dimensions do not match the header.")
    if image.ndim == 2:
        return cv2.cvtColor(image, cv2.COLOR_GRAY2RGBA)
    if image.ndim == 3 and image.shape[2] == 3:
        return cv2.cvtColor(image, cv2.COLOR_BGR2RGBA)
    if image.ndim == 3 and image.shape[2] == 4:
        return cv2.cvtColor(image, cv2.COLOR_BGRA2RGBA)
    raise ImageryError("Unsupported PNG channel layout.")


def encode_image(pixels, format="PNG", *, quality=87, optimize=False, compress_level=6):
    import cv2
    fmt = format.upper()
    a = _native(pixels)
    if fmt == "PNG":
        suffix = ".png"
        params = [cv2.IMWRITE_PNG_COMPRESSION, int(compress_level)]
    elif fmt in ("JPEG", "JPG"):
        if a.shape[2] != 3:
            raise ImageryError("Flatten RGBA explicitly before JPEG encoding.")
        suffix = ".jpg"
        params = [cv2.IMWRITE_JPEG_QUALITY, int(quality), cv2.IMWRITE_JPEG_OPTIMIZE, int(bool(optimize))]
    else:
        raise ImageryError("Unsupported display output format.")
    ok, data = cv2.imencode(suffix, a, params)
    if not ok:
        raise ImageryError("Display image encoding failed.")
    return data.tobytes()


def encode_gif(frames, *, duration, loop=0):
    import cv2
    # Input is full opaque RGB panels, with explicit timing and no original metadata.
    if not 2 <= len(frames) <= 60 or not 200 <= duration <= 5000:
        raise ImageryError("Invalid display animation duration or frame count.")
    if any(a.shape != frames[0].shape or a.ndim != 3 or a.shape[2] != 3 for a in frames):
        raise ImageryError("Animation frames must share a full opaque RGB grid.")
    anim = cv2.Animation()
    anim.frames = [_native(a) for a in frames]
    anim.durations = [int(duration)] * len(frames)
    anim.loop_count = int(loop)
    ok, data = cv2.imencodeanimation(".gif", anim,
        [cv2.IMWRITE_GIF_QUALITY, cv2.IMWRITE_GIF_FAST_FLOYD_DITHER])
    if not ok:
        raise ImageryError("GIF encoding failed.")
    return data.tobytes()


def resize(pixels, size, method="bilinear"):
    import cv2
    filters = {"bilinear": cv2.INTER_LINEAR, "nearest": cv2.INTER_NEAREST_EXACT,
               "lanczos": cv2.INTER_LANCZOS4, "area": cv2.INTER_AREA}
    if method not in filters or len(size) != 2 or min(size) < 1 or size[0] * size[1] > MAX_DISPLAY_PIXELS:
        raise ImageryError("Invalid display resize dimensions/filter.")
    return cv2.resize(np.asarray(pixels), tuple(size), interpolation=filters[method])


def _box_axis(a, length, axis):
    """Integer-rounded box bins (nearest on enlargement), matching the old screen grid."""
    n = a.shape[axis]
    scale = n / length
    a = np.moveaxis(a, axis, 0)
    if length >= n:
        # Nearest centre when the box is narrower than a source sample.
        indexes = np.minimum(n - 1, np.floor((np.arange(length) + .5) * scale).astype(int))
        return np.moveaxis(a[indexes], 0, axis)
    # Non-overlapping rounded source bins need no full-size cumulative buffer.
    bounds = np.floor(np.arange(length + 1) * scale + .5).astype(int)
    bounds[0], bounds[-1] = 0, n
    count = np.diff(bounds).reshape((length,) + (1,) * (a.ndim - 1))
    sums = np.add.reduceat(a, bounds[:-1], axis=0, dtype=np.uint32)
    out = (sums + count // 2) // count
    return np.moveaxis(out.astype(np.uint8), 0, axis)


def box_rgba(pixels, size):
    """Box-resample with premultiplied alpha so invalid RGB cannot bleed into valid pixels."""
    a = np.asarray(pixels)
    if a.shape[:2] == (size[1],size[0]):
        return a.copy()
    alpha = a[:, :, 3:4].astype(np.uint16)
    premult = a.copy()
    premult[:, :, :3] = ((a[:, :, :3].astype(np.uint16) * alpha + 127) // 255).astype(np.uint8)
    if a.shape[0] * size[0] > MAX_DISPLAY_PIXELS:
        out = _box_axis(_box_axis(premult, size[1], 0), size[0], 1)
    else:
        out = _box_axis(_box_axis(premult, size[0], 1), size[1], 0)
    alpha = out[:, :, 3:4].astype(np.uint16)
    rgb = out[:, :, :3].astype(np.uint16) * 255
    out[:, :, :3] = np.minimum(rgb // np.maximum(alpha, 1), 255).astype(np.uint8)
    return out


def canvas(width, height, color):
    return np.full((height, width, 3), color, dtype=np.uint8)


def paste_rgb(target, source, xy=(0, 0), mask=None):
    """Composite a bounded RGB(A) source into an RGB panel in place."""
    x, y = xy
    h, w = source.shape[:2]
    area = target[y:y+h, x:x+w]
    if mask is None and source.shape[2] == 4:
        mask = source[:, :, 3]
    if mask is None:
        area[:] = source[:, :, :3]
    else:
        alpha = np.asarray(mask, dtype=np.uint16)[:, :, None]
        area[:] = ((source[:, :, :3].astype(np.uint16) * alpha + area.astype(np.uint16) * (255 - alpha) + 127) // 255).astype(np.uint8)


def label_rgb(target, text, xy, color=(255, 255, 255)):
    """Draw a simple locale-independent display label; original Unicode stays in metadata."""
    import cv2
    # The Hershey font is ASCII; replace unsupported glyphs predictably rather than fail.
    x, y = xy
    text = str(text).encode("ascii", "replace").decode("ascii")
    cv2.putText(target, text, (x, y + 11), cv2.FONT_HERSHEY_SIMPLEX, .38,
                tuple(color), 1, cv2.LINE_AA)


class PreviewImage:
    """Small compatibility surface for the internal RGBA preview/save workflow."""
    mode = "RGBA"

    def __init__(self, pixels):
        self.pixels = pixels
        self.height, self.width = pixels.shape[:2]
        self.size = (self.width, self.height)

    def __array__(self, dtype=None, copy=None):
        return np.asarray(self.pixels, dtype=dtype, copy=copy)

    def save(self, destination, format=None, **kwargs):
        if format is None:
            format = "PNG" if hasattr(destination,"write") else Path(destination).suffix[1:]
        raw = encode_image(self.pixels, format, **kwargs)
        if hasattr(destination, "write"):
            destination.write(raw)
        else:
            Path(destination).write_bytes(raw)
