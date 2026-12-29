"""Resident local RGB super-resolution processors."""
from pathlib import Path
from threading import RLock
from .models import load_model
from .raster import enhance
from ...imagery.io import local_tiff, output_tiff

_LOCK = RLock()


class SuperResolution:
    """Reuse verified models within a process. No imagery leaves the machine."""

    def run(self, source, destination, *, method="lanczos", scale=2, region=None,
            mode="fast", allow_download=False, weights_dir=None, progress=None):
        source, destination = local_tiff(source), output_tiff(destination)
        if type(scale) is not int or scale not in (2, 4):
            raise ValueError("Use scale 2 or 4.")
        if method not in {"lanczos", "swinir", "realesrgan"} or mode not in {"fast", "original"}:
            raise ValueError("Unknown super-resolution method or mode.")
        progress = progress or (lambda message: None)
        with _LOCK:
            model = load_model(method, scale, progress, mode, allow_download=allow_download, weights_dir=weights_dir)
            return enhance(source, destination, model, scale, region, progress)
