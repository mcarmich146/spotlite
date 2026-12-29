# Analytics roadmap

Prioritize operations that make Satellogic imagery easy to use and valuable
across applications; keep each processor independent, documented, and testable.

| Priority | Candidate | Why it matters / validation |
| --- | --- | --- |
| P0 | Remote COG ranges, low-resolution overviews and tile/chip cache | Avoid downloading full strips; range and signed URL renewal security, latency benchmarks |
| P0 | Automated image QC: blur, band misalignment, geometric residuals, usable area | Exclude corrupt observations; compare to human quality labels |
| P0 | Robust feature-based affine registration, local deformation/RPC correction | More robust over look angles and terrain; ground control, RMSE and confidence |
| P0 | Time-series stack, temporal median/percentile cloud-free compositing | Stable basemap and change baseline; masks, radiometric harmonization |
| P1 | Multitemporal spectral change (NDVI/NDWI derivatives, vegetation stress) | Agriculture, forestry, flood; calibrated bands and ground truth |
| P1 | Object detection/segmentation with local model adapters | Vehicles, buildings, vessels, well pads; versioned training sets, per-class precision/recall |
| P1 | Change polygons and anomaly detection | Identify new construction/land disturbance; align imagery first, filter acquisition differences |
| P1 | Pan-sharpening / band alignment / false color / contrast | Better interpretation, no overstated resolution or invented spectral data |
| P1 | Contact sheets, temporal GIF/MP4, STAC/GeoJSON export, coverage heatmaps | Portable repeatable evidence and easy integration into external platforms |
| P2 | Model-based cloud/shadow, snow and water masks | Calibrated scene QA across seasons/biomes; labeled validation |
| P2 | Solar/shadow measures, height estimates where acquisition supports them | Uncertainty from viewing/sun geometry; compare to measured benchmarks |
| P2 | Road/asset condition, construction and infrastructure monitoring templates | Domain workflows combining reusable chips, registration, segmentation and evidence |
| P2 | Native-resolution SR calibration and objective benchmarking | Apply simulated degradations and compare to higher-resolution independent references; inspect hallucinations |
| P2 | DAG workflows and durable analytic cache | Parameter/input/version keyed provenance, idempotent scheduling and result contracts; per-contract cache scope |

Add processors via the registry, starting with a pure function or a small
stateful engine. Specify input products/bands, output schema and uncertainty,
runtime/VRAM budget, synthetic tests, real-world benchmark and licensing.
Avoid using generative enhancement before quantitative change detection unless
validated changes are robust to the enhancement.

## Implemented on the lab redesign

- Bounded remote COG range reader and per-session LRU, exact catalogue
  selection, secure redirect handling; live-provider performance remains a
  release gate.
- Image QA (relative sharpness, contrast, band offsets, validity/cloud
  heuristic), translation and robust affine ties. RPC/DEM/local deformation
  correction is still unimplemented.
- Masked temporal median and support, first-valid/feather mosaic with source
  count, signed change regions, portable TIFF/COG and GeoJSON exports.
- Local background-normalized RGB change scan, imported reviewed PadPulse
  timeline and opt-in structured vision re-review. It does not replace
  independently trained/calibrated activity or segmentation models.
- Display transforms, contact sheets, temporal GIFs, timeline JSON, durable
  content-keyed job result cache, and private interactive demo lab.

Next recommend: (1) independent geolocation and SR validation corpus, (2) reliable
pixel cloud/shadow/quality model benchmark, (3) archive-to-chip time-series
builder for arbitrary AOIs with field validation, (4) trained object detection
and segmentation adapters, (5) calibrated multispectral composites and indices,
(6) distributable STAC collections and coverage/recency heatmaps, (7) true
per-contract cache and DAG orchestration for hosted applications.
