"""Console entry point. Output JSON is safe catalogue metadata or local results."""
import argparse
from dataclasses import asdict, is_dataclass
import json
from pathlib import Path
import sys

from . import Settings, SatellogicClient
from .analytics import registry
from .errors import SpotliteError


def _json(value):
    return json.dumps(value, default=lambda v: asdict(v) if is_dataclass(v) else str(v), indent=2, allow_nan=False)


def main(argv=None):
    p = argparse.ArgumentParser(prog="spotlite", description="Satellogic imagery and analytics SDK")
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("analytics")
    search = sub.add_parser("search")
    search.add_argument("--start", required=True)
    search.add_argument("--end", required=True)
    search.add_argument("--bbox", type=float, nargs=4, required=True)
    search.add_argument("--collection", default="quickview-visual-thumb")
    search.add_argument("--max-cloud", type=float)
    search.add_argument("--max-gsd", type=float)
    search.add_argument("--min-sun-elevation", type=float)
    outcome = sub.add_parser("outcome")
    outcome.add_argument("outcome_id")
    outcome.add_argument("--collection", default="quickview-visual")
    download = sub.add_parser("download")
    download.add_argument("outcome_id")
    download.add_argument("directory")
    download.add_argument("--item", action="append", required=True)
    download.add_argument("--collection", default="quickview-visual")
    for cmd in (search,outcome,download):
        cmd.add_argument("--contract")
        cmd.add_argument("--env-file", type=Path, help="Read one private Spotlite configuration file")
    sr = sub.add_parser("sr")
    sr.add_argument("source")
    sr.add_argument("destination")
    sr.add_argument("--method", choices=["lanczos","swinir","realesrgan"], default="lanczos")
    sr.add_argument("--scale", choices=[2,4], type=int, default=2)
    sr.add_argument("--region", nargs=4, type=int)
    sr.add_argument("--mode", choices=["fast","original"], default="fast")
    sr.add_argument("--download-weights", action="store_true")
    register = sub.add_parser("coregister")
    register.add_argument("reference")
    register.add_argument("moving")
    register.add_argument("destination")
    register.add_argument("--max-shift", type=int, default=32)
    register.add_argument("--reference-band", type=int, default=1)
    register.add_argument("--moving-band", type=int, default=1)
    cloud = sub.add_parser("cloud")
    cloud.add_argument("source")
    chip = sub.add_parser("chip")
    chip.add_argument("source")
    chip.add_argument("destination")
    chip.add_argument("--bounds", nargs=4, type=float, required=True)
    chip.add_argument("--bounds-crs", default="EPSG:4326")
    index = sub.add_parser("index")
    index.add_argument("source")
    index.add_argument("destination")
    index.add_argument("--positive-band", type=int, required=True)
    index.add_argument("--negative-band", type=int, required=True)
    index.add_argument("--name", default="normalized_difference")
    mosaic = sub.add_parser("mosaic")
    mosaic.add_argument("destination")
    mosaic.add_argument("sources", nargs="+")
    cog = sub.add_parser("cog")
    cog.add_argument("source")
    cog.add_argument("destination")
    diff = sub.add_parser("difference")
    diff.add_argument("reference")
    diff.add_argument("moving")
    diff.add_argument("destination")
    diff.add_argument("--band", type=int, default=1)
    phase = sub.add_parser("wellpad")
    phase.add_argument("manifest", help="JSON list of Frame objects with paths, captured_at, gsd, sensor, frame_id")
    phase.add_argument("--allow-external", action="store_true")
    args = p.parse_args(argv)
    try:
        cmd = args.command
        if cmd == "analytics":
            result = registry.names()
        elif cmd in ("search","outcome","download"):
            settings = Settings.from_env_file(args.env_file) if args.env_file else Settings.from_env()
            with SatellogicClient(settings) as client:
                if cmd == "search":
                    items = client.search(start=args.start, end=args.end, bbox=args.bbox, collection=args.collection,
                                          max_cloud=args.max_cloud, max_gsd=args.max_gsd, min_sun_elevation=args.min_sun_elevation,
                                          contract=args.contract)
                    result = {"type": "FeatureCollection", "features": [i.feature() for i in items]}
                elif cmd == "outcome":
                    items = client.outcome(args.outcome_id, collection=args.collection, contract=args.contract)
                    result = {"type": "FeatureCollection", "features": [i.feature() for i in items]}
                else:
                    result = client.download_tiles(args.outcome_id, args.item, args.directory,
                                                   collection=args.collection, contract=args.contract)
        elif cmd == "sr":
            result = registry.run("super_resolution", args.source, args.destination, method=args.method,
                                  scale=args.scale, region=args.region, mode=args.mode, allow_download=args.download_weights,
                                  progress=lambda s: print(s, file=sys.stderr))
        elif cmd == "coregister":
            result = registry.run("coregistration", args.reference, args.moving, args.destination,
                                  max_shift=args.max_shift, reference_band=args.reference_band, moving_band=args.moving_band)
        elif cmd == "cloud":
            result = registry.run("cloud_screen", args.source)
        elif cmd == "chip":
            result = registry.run("chip", args.source, args.destination, bounds=args.bounds, bounds_crs=args.bounds_crs)
        elif cmd == "index":
            result = registry.run("normalized_difference", args.source, args.destination, positive_band=args.positive_band,
                                  negative_band=args.negative_band, name=args.name)
        elif cmd == "mosaic":
            result = registry.run("mosaic", args.sources, args.destination)
        elif cmd == "cog":
            result = registry.run("cog", args.source, args.destination)
        elif cmd == "difference":
            result = registry.run("difference", args.reference, args.moving, args.destination, band=args.band)
        else:
            from .analytics.wellpad import Frame
            with Path(args.manifest).open("rb") as handle:
                content = handle.read(1024**2+1)
            if len(content) > 1024**2:
                raise ValueError("Manifest too large.")
            data = json.loads(content)
            if not isinstance(data, list):
                raise ValueError("Manifest must be a JSON list.")
            result = registry.run("well_pad_phase", [Frame(**r) for r in data], allow_external=args.allow_external)
        print(_json(result))
        return 0
    except (SpotliteError, ValueError, TypeError, OSError, ImportError, RuntimeError):
        # Raw upstream exceptions can contain signed URLs, keys or paths. Never
        # print them at a CLI boundary, except our intentionally safe errors.
        exc = sys.exc_info()[1]
        message = str(exc) if isinstance(exc, SpotliteError) else "Operation failed; check inputs, local dependencies and permissions."
        print(f"spotlite: {message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
