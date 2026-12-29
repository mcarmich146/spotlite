"""Build an RGB mosaic from an already staged three-strip archive batch."""
import argparse
from pathlib import Path
import time

from ..config import Settings
from ..errors import ImageryError, SpotliteError
from .l1c import L1CWorkspace
from .store import LabStore


def finish(workspace, outcomes, *, download=False, dem=None, resolution=.8, progress=print):
    """Process only the named, staged archive captures. Never submit or resume orders."""
    state = workspace.state()
    ids = list(outcomes)
    if (state["busy"] or state["mode"] != "archive" or len(ids) != 3 or len(set(ids)) != 3
            or ids != [s["id"] for s in state["sources"]]
            or ids != [c["outcome_id"] for c in workspace.model["batch"]]
            or ids != [o["outcome"] for o in state["orders"] if o["status"] == "staged"]
            or len(state["orders"]) != 3):
        raise ImageryError("Stage these three L1C products in the specified order first.")
    if (type(download) is not bool or download == (dem is not None)
            or dem is not None and dem not in state["dems"]):
        raise ImageryError("Choose one local WGS84 ellipsoid DEM or enable public terrain download.")
    if type(resolution) not in (float, int) or not .5 <= resolution <= 5:
        raise ImageryError("Choose a grid spacing of 0.5–5 metres.")

    def run(action, **options):
        current = workspace.start(action, options)
        previous = None
        while True:
            if current["error"]:
                raise ImageryError(current["error"])
            if current["progress"] and current["progress"] != previous:
                previous = current["progress"]
                progress(previous)
            if not current["busy"]:
                return current
            time.sleep(.2)
            current = workspace.state()

    if download:
        dem = run("terrain", download=True)["terrain_file"]
    prepared = run("ortho", height=None, dem=dem, resolution=resolution)
    result = run("mosaic", preview=prepared["preview"]["image"], method="seam",
                 balance=True, gamma=1., feather_px=32, cutlines=[None]*3)["result"]
    path = workspace.file(*result["download"].split("/")[-2:])
    report = result["report"]
    progress(f"Valid coverage {report['coverage_fraction']:.1%}, overlap {report['overlap_fraction']:.1%}.")
    for warning in report["warnings"]:
        progress(warning)
    if 0 in report["selected_pixels_by_strip"]:
        progress("One or more strips contributed no primary pixels. Review the cutlines in the Lab.")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("outcomes", nargs=3, metavar="OUTCOME")
    parser.add_argument("--root", type=Path, default=Path("runtime/lab"))
    parser.add_argument("--env-file", type=Path, default=Path(".env"))
    parser.add_argument("--resolution", type=float, default=.8)
    terrain = parser.add_mutually_exclusive_group(required=True)
    terrain.add_argument("--dem", help="WGS84 ellipsoidal GeoTIFF name in the Lab's l1c/dem directory")
    terrain.add_argument("--download-terrain", action="store_true",
                         help="Fetch public Copernicus GLO-30 and EGM2008 data for the batch")
    args = parser.parse_args(argv)
    try:
        settings = Settings.from_env_file(args.env_file, env={})
        workspace = L1CWorkspace(LabStore(args.root), settings)
        try:
            print(finish(workspace, args.outcomes, download=args.download_terrain,
                         dem=args.dem, resolution=args.resolution))
        finally:
            workspace.close()
    except SpotliteError as exc:
        parser.exit(1, str(exc) + "\n")


if __name__ == "__main__":
    main()
