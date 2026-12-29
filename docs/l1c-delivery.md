# Stage L1C imagery for orthorectification

Use the `geo` or `lab` extra. A single L1C strip can contain several anchor
frames, each with its own sensor model. Stage each strip into a separate
directory and pass **all** of its frames to the orthorectification step.

## From an existing order

Use the order ID exactly as Aleph returned it, including any leading zeros.
The outcome ID is the `satl:outcome_id` of the selected Quickview capture.
The following read-only operation uses the SDK's configured contract. It
cannot create a new order.

```python
from pathlib import Path
from spotlite import SatellogicClient
from spotlite.api.l1c_delivery import DeliveryPending, stage_order

def fetch_closed_order(order_id, outcome_id):
    destination = Path("runtime/l1c") / outcome_id
    with SatellogicClient() as client:
        try:
            return stage_order(client, order_id, outcome_id, destination)
        except DeliveryPending:
            return None
```

The higher-level order workflow checks for a closed order first. A closed
order may still be waiting for its package. When this function returns
`None`, recheck the **same order** later. A rejected or failed delivery
raises an error. Review the order in Aleph before taking further action.

## From a local delivery

For an existing Satellogic package, use the original ZIP or the expanded
directory of a single product version. Keep the destination outside that
directory. These calls run offline.

```python
from spotlite.api.l1c_delivery import load_staged, stage_local

def import_delivery(package, outcome_id, destination):
    return stage_local(package, outcome_id, destination)

def reopen_delivery(outcome_id, destination):
    return load_staged(destination, outcome_id)
```

The result is a chronological list of `L1CFrame` objects. Each contains an
`analytic` four-band uint16 TIFF path, an optional `rpc` text path, an
optional `cloud` mask path, a local `metadata` JSON path and the inferred
`band_order`. If `rpc` is absent, embedded RPCs must be valid. Reopening
checks the outcome, file checksums and sensor geometry. Pass
`order_id=...` to `load_staged` when a specific order is required.

### Reusing a destination

An outcome can be reprocessed with a new product version. For local imports,
Spotlite records a SHA-256 fingerprint in `delivery.json`. A ZIP fingerprint
covers the original bytes, so repacking the same files also changes it. A
directory fingerprint covers the sorted relative names, sizes and contents of
all regular files. Moving the entire directory is safe. The index never stores
the inbox path or the internal directory listing.

Calling `stage_local` again checks the input fingerprint and the staged data.
If the source changed, Spotlite leaves the existing delivery untouched. Use a
fresh destination for the replacement. Older staged products without an input
fingerprint can still be opened with `load_staged`. They cannot establish that
an inbox package matches the staged version.

### Matching frames and sensor models

The [published L1C example](https://developers.satellogic.com/data/processing-levels/ortho-ready.html)
uses the frame prefix `20250930_025801_143_SN45_L1C_MS`. The analytic TIFF
and its `_analytic_rpc.txt` file share that prefix. A frame's STAC item ID
also includes the processing version and outcome UUID. Spotlite accepts JSON
and GeoJSON records, including a scene FeatureCollection. It checks both the
embedded and text RPCs when both exist. A sidecar-only or embedded-only frame
must still have a valid sensor model.

Some L1C cloud masks omit up to four columns on the right. Spotlite accepts
this only for a single-band uint8 mask with the same height and identical
embedded RPCs as its image. It checks the original mask against the provider
manifest when available. The staged copy retains the original pixel positions
and fills missing columns with zero (unknown), so those pixels are excluded
from orthorectification. The local STAC record stores the original mask
checksum and the number of added columns alongside the staged checksum.
The analytic image, RPC file and same-size masks remain byte-for-byte intact.

Repeated ancillary names in separate folders are allowed. A repeated raster
or RPC basename is ambiguous and stops the import. An identical STAC feature
listed in both a scene summary and its per-frame document counts once.
Conflicting records for the same frame stop the import.

## Storage and verification

- Staging reads all delivery pages, checks order, outcome, contract when
  provided, processing level and delivery state, and downloads the
  `assets.delivery.href` ZIP. It uses the SDK's restricted HTTPS asset
  transport. Package-internal URLs are never requested.
- Each selected raster must have matching L1C STAC metadata. The importer
  checks RPCs and pairs any cloud mask to the same frame. It ignores previews
  and rewrites STAC asset references to local filenames. Original ZIPs and
  signed URLs are excluded from the staged output.
- When a provider checksum manifest is present, each consumed STAC record,
  raster and RPC file must match its SHA-256 entry. These checks detect
  corruption. To authenticate the publisher, separately verify the original
  package using [Satellogic's signature instructions](https://developers.satellogic.com/data/digital-signature.html).
- The default `max_bytes` is 8 GiB per strip. It caps total transferred ZIP
  bytes and total expanded bytes separately. Leave space for the current
  ZIP and the unpacked frames at the same time. Each package allows up to
  1,024 entries and 1 GiB per member. Each strip allows up to 64 frames.
- Validation happens in a private temporary directory. The entire strip is
  published together.

See the [L1C packaging specification](https://developers.satellogic.com/data/processing-levels/ortho-ready.html)
and [Aleph API examples](https://developers.satellogic.com/aleph-v2/api/examples/python_examples.html).
