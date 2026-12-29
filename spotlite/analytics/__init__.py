"""Lazy, extensible analytics registry."""
from importlib import import_module

_BUILTINS = {
    "super_resolution": ("spotlite.analytics.sr", "SuperResolution"),
    "coregistration_affine": ("spotlite.analytics.registration", "coregister_affine"),
    "coregistration": ("spotlite.analytics.registration", "coregister"),
    "cloud_screen": ("spotlite.analytics.cloud", "screen"),
    "well_pad_phase": ("spotlite.analytics.wellpad", "detect"),
    "normalized_difference": ("spotlite.imagery.transforms", "normalized_difference"),
    "pixel_chip": ("spotlite.imagery.transforms", "pixel_chip"),
    "chip": ("spotlite.imagery.transforms", "chip"),
    "cog": ("spotlite.imagery.transforms", "to_cog"),
    "difference": ("spotlite.imagery.transforms", "difference"),
    "temporal_change_scan": ("spotlite.analytics.temporal", "scan"),
    "quality": ("spotlite.analytics.quality", "evaluate"),
    "temporal_median": ("spotlite.analytics.composite", "temporal_median"),
    "change_regions": ("spotlite.analytics.change", "regions"),
    "regrid": ("spotlite.imagery.grid", "regrid"),
    "false_color": ("spotlite.imagery.visual", "false_color"),
    "pansharpen": ("spotlite.imagery.visual", "pansharpen"),
    "contact_sheet": ("spotlite.imagery.visual", "contact_sheet"),
    "registered_animation": ("spotlite.analytics.animation", "registered_animation"),
    "animation": ("spotlite.imagery.visual", "animation"),
    "mosaic": ("spotlite.imagery.transforms", "mosaic"),
}


class AnalyticsRegistry:
    """Register trusted callables in process; never import user-provided strings."""
    def __init__(self):
        self._custom = {}

    def names(self):
        return tuple(sorted(set(_BUILTINS) | self._custom.keys()))

    def register(self, name, processor):
        if not isinstance(name, str) or not name.isidentifier() or name in self.names() or not callable(processor):
            raise ValueError("Use an unused identifier and a trusted callable.")
        self._custom[name] = processor

    def get(self, name):
        if name in self._custom:
            return self._custom[name]
        if name not in _BUILTINS:
            raise KeyError("Unknown analytic.")
        module, attr = _BUILTINS[name]
        return getattr(import_module(module), attr)

    def run(self, name, /, *args, **kwargs):
        processor = self.get(name)
        if name == "super_resolution":
            processor = processor().run
        return processor(*args, **kwargs)


registry = AnalyticsRegistry()
