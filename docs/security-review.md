# Spotlite major redesign — security review
**Review date:** 2026-12-20. **Baseline:** GitHub main,
`46618308f1d500cca3fe5481dcc9bc6746ebac07`. Local clone from matching
committed checkout, excluding its uncommitted changes. Scope: tracked baseline
Python/package files, reachable history pattern scan, new SDK code, synthetic
tests and selected published dependency advisories. No real credentials were
tested, no orders submitted and no licensed imagery transmitted.

## Findings and actions

| Severity | Finding | Evidence in baseline | Redesign disposition |
| --- | --- | --- | --- |
| Critical if genuine | Potential secret in public Git history | Four historical README blob versions contain a quoted literal KEY_SECRET value (17 characters, no obvious placeholder marker). The current tree does not contain it. Value intentionally withheld. | **Unresolved operational incident.** Rotate/revoke if real; review logs and access, inspect secret scanning alerts, coordinate history remediation after rotation. No history rewrite performed. |
| High | Auth headers logged | search.py around 159 logs complete credential headers. task.py around 281–288 logs GET/POST/PATCH headers. spotlite.py implicitly enables DEBUG file logging. | Removed obsolete client and global logging side effects. Secret fields excluded from repr, SDK error messages redact response body and URL. |
| High | Signed asset URLs and delivery payloads logged | tile.py around 194 logs analytic URL; task.py around 242–270 logs raw delivery response/URL. | Removed legacy downloader; metadata/GeoJSON excludes private asset hrefs. Raw provider operational responses remain sensitive and must stay server-side. |
| High | Untrusted URL and redirect behavior | Legacy tile downloads and raster URL processing accept catalogue targets, tasks use direct requests/urllib calls. Default redirects and inherited netrc/proxy configuration introduce confidentiality and SSRF risks. | Fixed auth/control hosts; explicit asset path/host rules, HTTPS only, redirect validation per hop, no API credentials for storage, fresh session ignoring netrc/proxy. No public URL input. Storage hostname allowlist remains broad for S3 and CloudFront delivery compatibility; enforce egress policy in hosted environments. |
| High | Obsolete dependency pins | requirements.txt, setup.py and misspelled pypackage.toml duplicated dozens of 2023 pins including requests 2.31.0, urllib3 2.0.7, Pillow 10.2.0. | Single standard pyproject, minimal core, optional geo/SR extras, reviewed floors below, continuous audit and Dependabot configuration. A full current vulnerability scan is pending network access. |
| High | Unsafe legacy file/download processing | Legacy functions derive paths from catalogue metadata and use remote URLs; no consistent byte, page or image budgets, direct writes and partial artifacts possible. | SHA-256-generated output names, exact selection re-query, size bounds, TIFF signature, temporary staging, no overwrite, mask-aware local processing and bounded chip/SR operations. Native image decoders remain a risk. |
| Medium | Hidden partial coverage | Legacy search catches errors and can return None or omit failed date chunks. | Typed errors, repeated cursor/modified query/page cap detection, exact outcome/collection checks. No silent completion of failed pagination. |
| Medium | Mutating requests and retries | Legacy task methods callable without confirmation; invalid filter could fall back to all tasks. | Explicit confirmation for billed orders/cancellations; never retry writes automatically; safe endpoints. Raw order schema must be checked against contract documentation by the integrator. |
| Medium | Credentials and test hygiene | Old ignore pattern excluded `config.py`, all JSON and all tests; no .env exclusion or tracked automated tests. | Restrict ignores to secrets, runtime products, caches; committed template only, tests and CI. |
| Medium | Model checkpoint deserialization | New learned SR requires PyTorch checkpoint loading. | Known release filenames and SHA-256 hashes only, explicit opt-in downloading, bounded HTTPS redirects/transfer, exact bytes verified before `torch.load(weights_only=True)`, minimum torch floor. No arbitrary checkpoint or model code. |
| Medium | Imagery sent externally | Phase detection with vision provider can disclose licensed imagery and sensitive sites. | Denied by default; local cloud screen, small encoded RGB chips and minimal metadata only, explicit allow_external, fixed OpenAI endpoint, store=false, schema/coverage validation. Confirm sharing rights/retention terms. |
| Medium | Analytics false positives | Model-generated detail, imperfect registration and phase inference can be misleading. | Output tags, cloud/validity masks, local translation quality/confidence checks, no asserted physical resolution, strict supported phases, observed dates only, abstentions. User should review original imagery and ground truth. |

## Dependency advisory verification (selected, not exhaustive)
- Requests: [GHSA-9hjg-9r4m-mvj7](https://github.com/advisories/GHSA-9hjg-9r4m-mvj7)
  describes a netrc credential leak fixed in 2.32.4; new floor 2.32.5.
- urllib3: [GHSA-vxq7-64xx-v4gw](https://github.com/advisories/GHSA-vxq7-64xx-v4gw)
  and [GHSA-gm62-xv2j-4w53](https://github.com/urllib3/urllib3/security/advisories/GHSA-gm62-xv2j-4w53)
  concern chunked response memory and decompression DoS; new floor 2.8.0.
- Pillow: [GHSA-xvh5-g6gv-559v](https://github.com/python-pillow/Pillow/security/advisories/GHSA-xvh5-g6gv-559v)
  and [GHSA-332p-7hrc-92wf](https://github.com/python-pillow/Pillow/security/advisories/GHSA-332p-7hrc-92wf)
  describe TIFF encoder memory safety issues patched in 13.0.0. New geo floor 13.0.0.
- PyTorch: [GHSA-53q9-r3pm-6pq6](https://github.com/advisories/GHSA-53q9-r3pm-6pq6),
  [GHSA-63cw-57p8-fm3p](https://github.com/pytorch/pytorch/security/advisories/GHSA-63cw-57p8-fm3p),
  and [GHSA-v32g-mr63-3j83](https://github.com/pytorch/pytorch/security/advisories/GHSA-v32g-mr63-3j83)
  show why weights-only mode alone is insufficient; new floor 2.15.0.
- Ranges are compatibility/security floors, **not** proof that future/resolved
  versions are vulnerability-free. Use an audited lock for production.

## Verification and release gates
- GitHub connector verified repository is public and baseline commit equals main.
  Direct GitHub SSH failed DNS resolution; an attempt to install pip-audit and
  Bandit from the available package index could not resolve packages. Actual GitHub Dependabot alerts were not accessible via the
  connected tool; review the repository Security tab before merging.
- Scanned reachable text blobs for selected private-key, OpenAI, GitHub, AWS and
  literal credential patterns. Only the historical README assignment matched.
  This is heuristic, not a full entropy/provider secret scan.
- 22 offline tests passed (including neural shape tests). Tests cover redirect credential isolation, malicious hosts, exact
  selection, repeated/changed pagination, retries, order confirmation, budgets,
  TIFF signature and atomic writes, geospatial grids/masks, phase schema and
  resolution restrictions, phase correlation, COG, change and SR.
- Existing PadPulse environment passes pip check, but it is not a clean
  installation of the new extras. Existing torch 2.13.0 is below the new
  security floor; CPU checkpoint smoke tests used trusted hash-matched weights
  with that environment, not 2.15.0: each SwinIR and Real-ESRGAN 2×/4× checkpoint produced expected pixels/grid dimensions on synthetic inputs. Current execution reports MPS unavailable. Wheel built successfully with no dependency resolution.
- Bandit and pip-audit are not installed locally; CI invokes both on resolved
  dependencies when network is available. No assertion of zero vulnerabilities.
- Before merging or publishing: rotate any historical secret, run GitHub secret
  scanning and Dependabot, install clean environments with new floors, resolve
  audit findings, run clean package build/testing (including supported Mac),
  verify read-only live archive/outcome/asset paths using a test contract,
  and evaluate registration accuracy and well-pad labels against ground truth.
- Hosted consumers should use process separation, egress controls, per-tenant
  contract authorization, storage quotas, timeout/deadline and queue limits;
  do not expose SDK's local file arguments directly to HTTP requests.

## Threat boundary
Inputs from the configured provider and local files may be corrupted. SDK does
not guarantee safety against malicious native TIFF/GDAL code, DNS compromise,
local filesystem races by another privileged user, or a compromised dependency.
The app deploying this SDK owns authorization, file paths and tenant isolation.

## Follow-up review: local imagery lab

**Scope:** new optional FastAPI lab, its asset and job boundaries, range reads,
demo staging, private offline artifact, analytic enhancements and regression
tests. The original historical secret-rotation/release gates above still apply.

| Concern | Mitigation / residual risk |
| --- | --- |
| Browser-origin attacks and local API DNS rebinding | Bind 127.0.0.1 only. Require literal loopback Host, matching Origin if present, and custom request header for writes. No CORS, denial of framing, restrictive CSP, same-origin resources, no-referrer/no-store. This prevents normal cross-origin browser requests, not a hostile local process. |
| File traversal or arbitrary providers | HTTP requests accept only opaque registered IDs; every path must canonically resolve inside the private lab root, no symlink aliases, SHA-256 fingerprints. Only validated asset identifiers, DEM basenames and generated output names are accepted. The L1C workspace has one dedicated order action. Local trusted TIFF uploads stream with 128 MiB cap and TIFF signature/driver/dimensions validation. Native TIFF decoder risks remain. |
| Cache poisoning / stale outputs | Job key includes version, explicit options and each exact asset fingerprint. Reuse verifies SHA-256 of completed outputs; result IDs validated atomically (including raster vs vector). Mutated staged sources are rejected. Keep runtime directories private, not shared between users/tenants. Precomputed demo records are local trusted artifacts. |
| Range response forgery or oversize transfer | Per-range bounded request/byte/LRU budgets, strict Content-Range and exact encoded length, required stable ETag/Last-Modified validator, no full-object fallback, no provider URL enters GDAL. Redirect sends Range only to storage, API credentials only to validated control host. Malicious native raster decoder/DNS compromise remains out of scope. |
| Billable L1C actions | The server accepts three outcome IDs, reviewed evidence hashes and explicit confirmation. It derives the order geometry and SKU, rechecks the whole trio and records intent before each POST. A local process with access to the Lab can act as the current user. The confirmation is a safeguard against mistakes, not authentication. |
| Private strip staging | Validate provider identities, hashes, paths, file budgets and RPCs. Use one writer, a separate 32 GiB soft budget and a 2 GiB disk reserve. Do not delete uncertain receipts or publish the runtime. See [L1C recovery](l1c-mosaics.md). |
| Queue and resource abuse | Maximum four queued/running jobs, one imaging worker, bounded job input counts/options, resource/pixel limits per processor, cache/preview asset caps, an 8 GiB soft storage quota for standard jobs, decoded sample budgets, explicit capped remote download and COG ranges. Not hardened for untrusted concurrent tenants; isolate jobs and enforce host storage quotas in a production service. |
| Privacy / licensed imagery | Staging reads specified local caches, outputs remain ignored under runtime. No live archive or external vision calls required by demos. OpenAI vision only with key, explicit per-job authorization and selected complete frames. Offline HTML embeds reduced-resolution private imagery: do not share without permission. |
| Image/label content injection | Escape external labels, model evidence and metadata before inserting into HTML. Do not execute model outputs. Offline embedded JSON escapes markup; offline policy prohibits network requests. |
| Accuracy | Mask-aware grids and relative registration, conservative abstention, shared display range when comparing difference, explicitly display-only neural SR/feather/Brovey. Well-pad local scan indicates relative visual change, not actual operations. |

The ASGI integration/processor tests include host/origin and CSRF rejection,
content and asset validation, input hash mutation detection, persisted output
cache, range budget/ETag/redirect isolation, raster windows, masks, affine ties,
temporal statistics, change polygons and result ID uniqueness. The staged
imagery is validated through actual local jobs (see lab guide). A managed
execution sandbox initially denied socket bind and local file browser navigation.
After the user launched the loopback service, live browser verification passed
for the timeline, registration comparison, mosaic cache and fresh MPS SR.
36 offline checks and all 24 staged real-data jobs passed; wheel inspected for
private runtime data and secrets. Full live archive, external vision and
clean security-floor install remain release gates. The
dependency audit and GitHub alerts remain pending, as described above; do not
treat the fallback environment as a production dependency validation.

## Beta candidate follow-up — 2026-12-24

- The old credential assignment pattern is present in four historical README
  revisions already reachable from the public baseline, not in the candidate
  tree. No verified revocation/rotation is documented. The public push remains
  gated on confirmation that the historical credential is invalid; do not
  share its value or open a ticket containing it. History remediation, if
  needed, requires separate coordination and is not part of this release.
- The original development checkout includes private example identifiers and
  other unfinished experimental work. The beta candidate moves known cache
  identifiers into an opt-in private profile and ships a generated data CLI.
  A publishable commit should use the sanitized tree directly on the existing
  remote main, not transmit the prior private demonstration commit history.
- The generated-data lab exercise sends no network calls, and exercises 13
  local processor operations and no-overwrite behavior. JavaScript tests cover
  fixed-anchor visual playback, ambiguous-frame exclusion, retained zoom/pan,
  late responses, and reviewed L1C controls. The test dataset is fictional and
  does not establish archive access, physical sensor accuracy or model accuracy.
- Fresh Mac wheel installation (Python 3.13) with the declared lab dependencies
  and optional torch 2.16.0 passed `pip check`. The installed package imports
  from its virtual environment outside the checkout. Earlier test suites ran on
  torch 2.15.0. No live order or provider credentials were used.
- Bandit medium/high scan reported zero findings. Current exact installed
  third-party dependency audit after upgrading pip to >=26.2 reports one
  remaining unpatched Pillow advisory, [CVE-2026-137940](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9).
  Its affected ImageMath division/modulo path is not used by Spotlite; all
  Pillow source decodes in the package are format-restricted PNG reads.
  This is not a guarantee about other decoders or downstream applications.
  Strict audit is deliberately not suppressed. Recheck and upgrade when a
  patched package is released; do not claim a clean dependency audit.
- Account-specific GitHub scanning/Dependabot alert status, historical secret
  closure and live archive validation remain gates before publication. The
  candidate is workbench software, not an authenticated hosted service.

## Beta candidate follow-up — 2026-12-28

- Revalidated the isolated civilian candidate at `3347387`: all 157
  offline Python tests (Python 3.13.13, torch 2.16.0) and all 12 JavaScript
  tests passed. `pip check` passed; Bandit medium/high scan reported zero
  findings and zero scanner errors. No live archive, orders, private data,
  or external vision calls were used.
- Rebuilt the `1.0.0b1` wheel without a dependency download, inspected its
  65 entries for unexpected runtime/secret/model/raster artifacts, and
  installed it into an isolated temporary target. Its synthetic demo
  successfully generated 15 fictional rasters across five frames. These
  checks do not establish safety against every possible input or leak.
- The current [Pillow advisory](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9)
  still lists versions through 13.0.0 as affected and no patched version.
  PyPI's newest release remains 13.0.0. The
  [upstream fix](https://github.com/python-pillow/Pillow/pull/10641) is merged
  but not in a published release. A strict audit of all 61 installed
  third-party distributions (excluding only the unpublished Spotlite beta
  itself) returned exactly one finding, CVE-2026-137940. The release gate
  remains open; no advisory was ignored, no unreleased source dependency
  was substituted, and no unsupported downstream safety claim is made.
- Historical credential invalidation is still unconfirmed. Do not push the
  candidate publicly or upload it to PyPI until the security gates are
  resolved. The separate synthetic showcase does not require installing
  this wheel or exposing live imagery credentials.

## Dependency replacement follow-up — 2026-12-28

- The repository owner reported that the historical credential has already
  been revoked. Do not retrieve it or test authentication against the old
  secret. Provider-side logs were not independently reviewed.
- Rather than ignore CVE-2026-137940 or substitute an unlabeled prerelease
  Pillow fork, the optional geospatial dependency closure now uses released
  `opencv-python-headless` 5.1.0.95 or later within major 5 and NumPy 2.
  Pillow was removed from package metadata, all runtime paths and tests;
  no mandatory transitive dependency requires it. CI explicitly checks that
  the `PIL` module is absent in both developer and neural test environments.
- A single bounded RGB/RGBA codec layer checks PNG signature, IHDR dimensions,
  8-bit depth and byte/pixel limits before native decoding. RGB channel order
  is explicit. JPEG previews are reconstructed from samples (no original
  metadata). PNG transparency, nodata compositing, animation count, frame
  timing/looping, label placement and cloud screening have regression tests;
  native decoders still require the same trusted local-workbench isolation.
  GIF colors are indexed and dithered, so individual GIF pixels are not
  quantitative evidence. Lanczos now uses the OpenCV Lanczos4 kernel and the
  cloud screen version advances to `rgb-3` for its NumPy box-resampling path.
  Generated synthetic comparisons are not a physical cloud-product calibration.
- The exact installed beta wheel was reinstalled into a separate environment
  without Pillow (module import absent), retaining the original environment
  unchanged. An unsuppressed strict audit of its 61 installed third-party
  distributions reported **no known vulnerabilities**; only Spotlite's own
  unpublished beta release was excluded from the database query. This is a
  package-advisory result, not an exhaustive native-library/security audit.
  `pip check` passed. All 162 installed-wheel offline Python tests and 12
  JavaScript tests passed; Bandit medium/high scan found zero findings/errors.
  The installed demo generated 15 entirely fictional rasters over five frames.
  The earlier Pillow package is no longer in this
  release candidate's dependency closure.
- The normal public repository release must still review the sanitized
  commit on the verified public baseline, and separately confirm live archive
  behavior, asset rights and account-specific repository security checks.
