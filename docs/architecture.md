# Architecture

```text
Your app / notebook / CLI / job worker
             │
       Spotlite public API
       ┌─────┴─────────────┐
       │                   │
   api/                 analytics/
   transport             registry
   catalog               SR (resident model cache)
   client                registration
   delivery              clouds / pad phases
       │                   │
   Satellogic       imagery/ (local GeoTIFF)
                      chip, mosaic, COG, index, change
                            │
                      optional OpenAI vision
                      (explicit permission only)
```

| Module | Responsibility |
|---|---|
| `config.py` | Explicit immutable settings, environment import and redacted repr |
| `api/transport.py` | OAuth token reuse/refresh, contract headers, bounded JSON, connection lifetime and read-only retry |
| `api/catalog.py` | Typed STAC item metadata; safe GeoJSON view |
| `api/client.py` | Fixed endpoint control API; exact outcome resolution, AOI/date search, verified pagination, selected download |
| `api/delivery.py` | Resolve S3-backed catalogue references, exact legacy lookup fallback, per-hop validation, staging and byte limits |
| `imagery/io.py` | Local TIFF boundary, no-overwrite outputs, resource checks |
| `imagery/transforms.py` | Chips, mosaics, spectral ratios, COG, signed change |
| `analytics/sr/` | Checkpoint registry, in-process network definitions, residency, overlapping windowed TIFF I/O |
| `analytics/cloud.py` | Local display RGB cloud/coverage heuristic |
| `analytics/registration.py` | Reproject and quality-gated residual shift |
| `analytics/wellpad.py` | Frame preparation, model interface and validated observation timeline |
| `analytics/__init__.py` | Lazy trusted processor registry |
| `cli.py` | Thin CLI over the SDK; sanitized failures and JSON |

## Design decisions

- API auth supports legacy, OAuth, bearer; one configured contract by default.
  A single client serializes provider JSON calls for token/session safety;
  applications needing parallel search should create separate clients.
- Catalogue searches return complete lists or raise `IncompleteSearch`.
  For continental discovery, partition by AOI or time and aggregate IDs.
- Discover via thumbnail first, then fetch full detail only when selected.
  No direct exposure of signed assets to client-side code.
- For long-running analytics workers, keep one process alive. The SR engine
  retains two loaded models and selects MPS/CPU/CUDA. Neural downloads are
  explicitly enabled, hash-matched and verified again on the actual bytes.
- File transformations do not modify original pixels or inputs in place.
  SR works on 8-bit RGB; output sampling decreases by requested scale but is
  not a validated resolution change. Use on chips or selected tiles, not
  massive whole strips. The processor builds internal overview levels.
- Registration currently solves **translation only**, after reprojecting;
  no affine, rotation, parallax or RPC corrections. Confidence is diagnostic
  not calibrated probability. Both sources must be georeferenced. Max 4 MP
  reference chip for bounded FFT memory; outputs float32 and include residual
  shift diagnostics.
- Phase review expects geometrically matched north-up chips, ideally native
  NewSat when evaluating equipment; 1–60 frames/run in overlapping batches.
  Excluded frames are Uncertain, not negative evidence. Coarser imagery
  cannot support operational phases. Keep evidence and source timestamps.
- Credentials are process-scoped. Contract-scoped raw order results are
  intended for backend integrations, not direct frontend serialization.
- Code origins: independent adaptation of NeonInsta `sr_lab` (network layouts,
  checkpoint fingerprints, windowed geospatial I/O and GPU tuning) and
  PadPulse `cloud_mask.py` (MIT, Zhu & Woodcock 2012 whiteness measure)
  and phase review concepts. No imported service, databases, data, credentials,
  model binaries or project runtime files are required or committed.
  Upstream checkpoints: [SwinIR](https://github.com/JingyunLiang/SwinIR),
  [Real-ESRGAN](https://github.com/xinntao/Real-ESRGAN). Confirm upstream model
  licensing and imagery rights for downstream commercial distribution.
