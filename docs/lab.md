# Spotlite Imagery Lab

A private loopback workstation application. The public-facing beta onboarding
uses only deterministic generated raster fixtures. These are fictional
scenes, not representations of a satellite capture or real-world location.

## Launch

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[lab]'
spotlite-demo --output runtime/synthetic-lab
spotlite-lab --root runtime/synthetic-lab --port 8797
```

Open `http://127.0.0.1:8797/`. Stage once and relaunch with the second command.
The demo command refuses an existing directory. The macOS launcher likewise
stages a separate synthetic manifest if no private lab already exists. Set
`SPOTLITE_LAB_ROOT` to explicitly select a permitted private local directory.
Do not expose this single-user service to the internet.

## Workspaces

| Workspace | No-account demonstration |
| --- | --- |
| Well-pad timeline | Five fictional dates, generated clearing, saved illustrative labels, zoom retention, local change screening / contact sheet |
| Archive explorer | Three fictional overlapping footprints; select tile and preview source; no actual provider inventory |
| Resampling | Lanczos 2×/4× on generated local raster; experimental learned SR only when explicitly configured |
| Register & change | Injected known translation and affine warp; inspect aligned result and before/after residual |
| L1B mosaic | Three overlapping same-source generated windows; first valid or feathered visual result; support-count raster |
| Animate time series | Fixed anchor and user-selected stable region, common validity mask, GIF and QA exclusions |
| Imagery tools | Generated or user-imported local data: QC, chips, band mapping, difference and COG |
| L1C mosaic | Separate reviewed whole-strip workflow, requires explicit archive configuration and write confirmation; never submitted by this demo |

The archive explorer also supports read-only live search, exact outcome lookup
and selected tile retrieval using your own authorized provider credentials.
Metadata cloud is not local pixel cloud and thumbnail spacing is not native GSD.
The optional local cloud/coverage screen is heuristic, not a cloud guarantee.
All dates and labels in the synthetic demo are exercises only. Physical ground
resolution or field outcomes cannot be inferred from the exercise images.

## Private caches and licensed imagery

Use an explicit isolated local manifest or import authorized GeoTIFF files. An
optional legacy PadPulse/NeonInsta cache adapter accepts a private profile rather
than a built-in site or archive ID. It is a compatibility adapter, not required
for normal SDK usage. Supply source directory paths you are allowed to read.
Do not commit the profile or runtime artifacts.

```sh
spotlite-stage --profile /private/staging-profile.json \
  --padpulse /private/approved-pad-cache --neoninsta /private/approved-image-cache \
  --output runtime/private-lab --no-weights
```

The profile is a JSON object with `outcome`, `source_tile`, `pad_site`,
`review_directory`, `review_file`, `mosaic_review_keys` (three distinct saved
review keys), `archive_tiles` (two saved image cache keys), `animation_frames`
(ordered frame IDs), and `animation_reference`. Use only your own licensed
cache metadata and saved review. The adapter checks source identities, geometry,
local pixel coverage and fingerprints. Live customer imagery rights are separate
from access rights. Never publish assets, generated private previews, reports
or profile metadata without permission. The beta includes no imagery cache or
live credential. Keep environment files private and use scoped credentials.

## Verification

The test suite exercises the ASGI lab using a fictional dataset, asserts no
network call, previews assets, and runs crop, quality, translation/affine
alignment, local change, mosaic, temporal composite, contact sheet, registered
animation, Lanczos resampling and COG. The archive API is separately tested with
mock responses. See [security review](security-review.md) for live and production
gates. A successful generated-data test is not a live vendor-service test.

## Deployment boundary

Do not expose the loopback lab on a public network. The application is intended
for a trusted local workstation, not as a multi-user hosted API. Disable
external vision unless each specific dataset may be shared; any billed L1C
operation requires explicit review. A public showcase should use generated or
rights-cleared static materials and never contain provider keys, private cache
metadata or direct links to local/private assets.
