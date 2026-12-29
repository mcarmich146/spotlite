"""Read-only example; pass a real outcome ID when authorized to access the contract."""
import argparse
from spotlite import SatellogicClient
from spotlite.analytics import registry

p=argparse.ArgumentParser()
p.add_argument("outcome")
p.add_argument("--tile", help="Exact item selected from returned footprint list.")
p.add_argument("--directory",default="outputs/example")
args=p.parse_args()
with SatellogicClient() as client:
    items=client.outcome(args.outcome)
    if args.tile is None:
        for item in items:
            print(item.id,item.grid,item.gsd,item.cloud_cover)
    else:
        files=client.download_tiles(args.outcome,[args.tile],args.directory)
        print(files[0])
        print(registry.run("cloud_screen",files[0]))
