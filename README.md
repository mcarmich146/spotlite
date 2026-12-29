# Spotlite
**A Python SDK for building applications on Satellogic imagery.**

Spotlite 1.0 beta candidate separates provider access, geospatial imagery operations and
analytics so you can assemble a workflow without reproducing authentication,
tile selection, raster processing or model integration in each app. The SDK is
local-first and has no dependence on NeonInsta, PadPulse, or personal credentials
from other projects.

## Quick start

Python 3.11+ (3.12 recommended). From an audited checkout or the built beta
wheel. Until a beta is published on PyPI, a bare `pip install spotlite` installs
the older stable release, not this candidate. Check the installed version with
`python -c "import spotlite; print(spotlite.__version__)"`.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[lab]'
spotlite analytics
spotlite-demo --output runtime/synthetic-lab
spotlite-lab --root runtime/synthetic-lab --port 8797
```

The entirely fictional generated demo requires no credentials, cache from
another project, satellite data, or vision provider. Open
`http://127.0.0.1:8797/`. The demo directory must not already exist; after the
first staging step simply relaunch the lab. For optional learned super-resolution
install `python -m pip install -e '.[sr]'`. API-only consumers can install
`python -m pip install -e .`. On Apple Silicon, use native arm64 Python/PyTorch
and set `SPOTLITE_DEVICE=auto` to prefer MPS, or `cpu` to force CPU. On systems
with CUDA, auto uses CUDA when MPS is unavailable. Neural models are experimental:
resampling or AI enhancement is not equivalent to physically higher resolution.

The optional `geo`, `lab`, and `sr` extras use NumPy 2 and headless OpenCV 5.1
or newer (current macOS wheels require macOS 15+), not Pillow. This keeps the
image codec stack out of the API-only install. PNG staging accepts bounded
8-bit display images. GeoTIFF source pixels and masks remain authoritative;
JPEG and GIF outputs are display-only, GIFs use indexed-color dithering, and
the Lanczos baseline uses OpenCV's Lanczos4 kernel. Embedded raster captions
use an ASCII-compatible font; the original label remains in structured data.
The internal RGBA preview object supports its existing `size`, `width`,
`height`, `mode`, array conversion and `save` workflow, but is not a general
Pillow `Image` object.

### Configuration

| Environment variable | Purpose |
| --- | --- |
| `SATELLOGIC_AUTH_MODE` | `oauth` (default), `bearer`, or `key_secret` for legacy header authentication |
| `SATELLOGIC_KEY_ID`, `SATELLOGIC_KEY_SECRET` | OAuth client or configured legacy credentials |
| `SATELLOGIC_BEARER_TOKEN` | Existing token, when using bearer mode |
| `SATELLOGIC_CONTRACT_ID` | Default scoped contract; explicit per-call override supported |
| `OPENAI_API_KEY` | Optional phase detector vision credentials |
| `OPENAI_MODEL` | Vision model supporting Responses structured output (default `gpt-4.1-mini`; override for your account) |
| `SPOTLITE_CACHE_DIR` | Model cache root, default `runtime/cache` |
| `SPOTLITE_DEVICE` | `auto`, `cpu`, `mps`, `cuda` |

The checkout launcher uses its own private `.env`. For the CLI pass
`--env-file .env` after `search`, `outcome` or `download`. The SDK accepts
`Settings.from_env_file(".env")`. Each reads named settings without running
shell commands or searching neighbouring projects. Existing environment
variables take precedence. For file-only settings use
`Settings.from_env_file(".env", env={})`. Leave real keys out of Git.
Use a secret manager or environment variables in deployed services.

## Example: search → select tiles → download → process

```python
from spotlite import SatellogicClient, Settings
from spotlite.analytics import registry

with SatellogicClient(Settings.from_env_file(".env")) as sat:
    captures = sat.search(
        start="2026-01-01", end="2026-12-19",
        bbox=(-123.2, 49.2, -123.0, 49.3),
        collection="quickview-visual-thumb", max_cloud=20,
    )
    if captures:
        outcome = captures[0].outcome_id
        tiles = sat.outcome(outcome, collection="quickview-visual")
        # Use item.feature() (GeoJSON) in your own map; let users choose IDs.
        if tiles:
            paths = sat.download_tiles(outcome, [tiles[0].id], "outputs/selection")
            registry.run("super_resolution", paths[0], "outputs/enhanced.tif",
                         method="lanczos", scale=2, region=(0, 0, 128, 128))
```

The archive distinguishes thumbnail footprints, full resolution
`quickview-visual` tiles and already-delivered `l1d-sr` tiles — thumbnail
sampling isn't native GSD. Retrieve thumbnails with `download_previews` where
the contract provides raster thumbnail assets. Use `outcome` to retrieve all
tile footprints, and select only necessary product tiles before download.
The SDK never requests new L1D-SR processing automatically. Existing L1D-SR
availability can be checked through the archive. To compare delivered SR
against the original, coregister chips and compare the same ground extent.

```sh
spotlite search --start 2026-01-01 --end 2026-12-19 \
  --bbox -123.2 49.2 -123.0 49.3 --max-cloud 20
spotlite outcome YOUR_OUTCOME_ID --collection quickview-visual
spotlite download YOUR_OUTCOME_ID outputs/selection --item YOUR_TILE_ID
spotlite sr input.tif enhanced.tif --method swinir --scale 2 --download-weights
spotlite coregister reference.tif moving.tif aligned.tif --max-shift 20
spotlite cloud input.tif
spotlite chip input.tif chip.tif --bounds -123.2 49.2 -123.19 49.21
spotlite index multispectral.tif ndvi.tif --positive-band 4 --negative-band 1 --name NDVI
spotlite cog enhanced.tif enhanced-cog.tif
spotlite difference reference.tif aligned.tif difference.tif
```

Choose actual band indices from the product metadata; examples assume NIR=4
and red=1 only for illustration. Use calibrated multispectral data, not
rendered Quickview RGB, for quantitative spectral indices.

## Local Imagery Lab

The optional local browser lab includes a well-pad timeline, archive explorer,
resampling, registration and change, L1B and L1C mosaics, co-registered
time-series animation and image tools. The quick start stages fictional RGB
fields, an injected alignment error and a fictional timeline. That data tests
the software, not actual satellite observations or model performance.

On macOS run `./launch-lab` or double-click `Launch Spotlite Lab.command` after
installing the lab extra. If a private manifest already exists, the launcher
retains it; otherwise it stages only generated data in a separate directory.
Live archive and fresh external vision review require explicit configuration.
See the [lab guide](docs/lab.md) for private data handling, test provenance and
limitations. No image redistribution rights are conveyed by any API credential.

### Whole-strip L1C mosaics

Run `./launch-lab --find-l1c-demo` with your archive credentials to find
three overlapping captures or resume previously submitted orders. Discovery
is read-only. The L1C workspace requires explicit review before any billable
order. It verifies whole-strip length ≤13 km, cloud cover of 0% and product
GSD ≤0.8 m. After delivery, use RPCs and terrain to prepare an aligned grid,
edit cutlines and export an 8-bit RGB GeoTIFF. See the
[L1C workflow and recovery guide](docs/l1c-mosaics.md).

## Built-in processors

Beta core: archive selection, quality screening, chips, registration, display
change, mosaics and local time-series tools. Optional neural enhancement,
relative phase review and live order workflows remain experimental; the demo
does not use them as proof of detection, physical accuracy or operational outcomes.

| Analytic | Implementation | Output |
| --- | --- | --- |
| Super-resolution | Lanczos, SwinIR-S, Real-ESRGAN+, 2×/4×, resident neural models, overlapping masked tiles | GeoTIFF with source extent and finer sampling, not guaranteed optical detail |
| Image co-registration | Translation or robust affine spatial ties after reprojection; overlap/peak/correlation checks | Float32 aligned GeoTIFF and alignment report |
| Well-pad phase detection | Same-area time series, local cloud screening, strict evidence-first vision classifier and change observations | Structured per-frame classifications and observed timeline segments |
| Cloud/coverage screen | Local display-RGB whiteness + texture heuristic (PadPulse-derived) | Cloud fraction, central cloud fraction, valid fraction, clear/cloud/unknown |
| Chip extraction | WGS84 or specified bounds, source grid and mask | Local GeoTIFF |
| L1C mosaic | RPC terrain correction, overlap color balancing, editable cutlines and feathered seams | RGB uint8 GeoTIFF, source count and JSON report |
| L1B mosaic | Aligned tiles, first-valid or display feathering | Mask-preserving GeoTIFF + optional observation support |
| Temporal median | Masked aligned stack and optional heuristic cloud exclusion | Median and observation count |
| Image QA | Cloud/coverage, relative sharpness, contrast and channel offset diagnostics | Structured diagnostics |
| Local temporal change | Subpixel registration + robust background tone matching and ROI residual screen | Per-observation relative candidate score / abstention |
| Change regions | Signed threshold and connected components | Candidate raster and WGS84 GeoJSON polygons |
| Visual transformations | Explicit RGB mapping, stretch and exploratory Brovey fusion | Display rasters |
| Evidence exports | Contact sheets, GIFs, timeline JSON | Portable local evidence |
| Spectral index | Generic normalized difference using explicit calibrated bands | Float32 NDVI/NDWI or other relevant ratio |
| Difference | Signed band difference on identical grid | Float32 difference raster, no implied attribution |
| COG export | GDAL COG writer with lossless compression and overviews | Cloud Optimized GeoTIFF |

Use `registry.register("custom_analysis", your_callable)` to add trusted
in-process functions. See [architecture](docs/architecture.md) and
[analytics roadmap](docs/roadmap.md) for expansion plans.

### Well-pad review

For an already chipped, same-ground time series:

```python
from pathlib import Path
from spotlite.analytics.wellpad import Frame, detect

frames = [
    Frame(Path("outputs/pad-2026-01-01.tif"), "2026-01-01T18:00:00Z", .7),
    Frame(Path("outputs/pad-2026-03-01.tif"), "2026-03-01T18:00:00Z", .7),
]
# Only when you are authorized to share these chips with OpenAI:
report = detect(frames, allow_external=True)
```

A custom local predictor can be supplied instead of using OpenAI. The phase
detector reports **visual hypotheses** only; it is not a verified oil-field
status feed. Do not assign an exact operational event date from asynchronous
satellite observations. Review evidence and compare against field records.

## Compatibility and security

This is a breaking redesign. The original Python API is on main and has not
been affected. See [migration](docs/migration.md) for public method changes.
[Security review](docs/security-review.md) lists findings and pending checks.
The optional lab is strictly loopback-only and not a hosted multi-tenant service. Hosted integrators must provide appropriate authorization, isolation, worker budgets and server-side credentials.

## Test

`python -m unittest discover -s tests -v` tests SDK, input guards and the synthetic lab end-to-end. `npm ci --ignore-scripts && npm test` exercises the JavaScript workflows, including zoom/pan, late image handling, fixed-anchor playback and L1C UI guards.


```sh
python -m pip install -e '.[dev,sr]'
python -m unittest discover -s tests -v
python -m pip check
python -m pip_audit --strict --skip-editable
bandit -r spotlite -ll
python -m build
```

Tests are offline, never submit tasks or call an external vision provider.
Neural shape tests require the optional SR extra. Model downloads are opt-in.
