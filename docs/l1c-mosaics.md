# Build an L1C mosaic

Choose **L1B mosaic** for aligned, ready-to-display tiles. Use **L1C mosaic**
to generate ortho-ready anchor frames for three whole captures, project them
onto one ground grid and edit which pixels each strip contributes.

## Start locally

Run these commands from the repository checkout. The Mac launcher opens a
browser. The optional flag starts a read-only search or resumes status checks
for an existing batch. It never creates orders.

```sh
# Only on first use if you have no .env or exported credentials
./launch-lab --configure
export SPOTLITE_LAB_PORT=8798
./launch-lab --find-l1c-demo
```

The launcher uses the private `.env` next to it. The server reads the same
Satellogic settings as the SDK, including `SATELLOGIC_CONTRACT_ID`. Process
environment variables have priority. You can also run the installed server
with `spotlite-lab --env-file .env --port 8798 --find-l1c-demo`
and open [the strip workspace](http://127.0.0.1:8798/#l1c). The archive badge
reports configuration. A successful catalogue search confirms connectivity.
Access to L1C depends on the selected contract. No OpenAI key is needed here.

The launcher opens a private browser tab that can submit orders. To enable
ordering in a new tab on the same Mac, open `runtime/lab/l1c/open-8798.html`
in Finder, substituting the running port. The file is owner-only and expires
when the Lab stops. Keep it private. A tab opened by typing the loopback URL
can still search, check existing orders and process local imagery. To submit,
use the launcher tab and confirm the three reviewed strips for this contract.

## Find, order and stage

1. **Find strips** accepts a WGS84 box and a period of up to three years.
   **Search archive** checks the most recent 48 qualifying Quickview outcomes
   in that box. Narrow the dates if the result is truncated.
   **Find a demo trio** tries ten small areas, beginning near Big Spring,
   Texas. It screens Quickview-visual hits using full-capture previews, then
   checks up to 24 shortlisted outcomes per area. It stops on the first area
   with a verified trio. Empty results are possible. On restart, the launcher
   verifies a saved, unsubmitted trio again before offering it for review.
   For a visual check, look up each outcome in **Archive explorer** with
   **Thumbnail footprints**, select the single result and read the whole COG
   window. The order review displays matching cached 20 m previews.
2. Review three overlapping footprints from distinct UTC dates. Each
   Quickview-visual tile needs GSD ≤0.8 m and reported cloud cover of 0%.
   The full-capture preview also needs 0% cloud. The order uses a solid polygon
   enclosing the complete capture. The search box never clips the order.
   The 13 km gate uses the projected strip length plus a 200 m safety margin.
   Ambiguous footprints use a conservative maximum span. See [the exact rejection rules](l1c-strips.md).
3. Confirm the default contract and any costs in Aleph. The Lab does not
   quote prices. Type `ORDER 3 L1C STRIPS` and click **Order 3 L1C strips**
   only when ready. The server rechecks the entire trio and looks up existing
   orders before the first potentially billable submission. It uses
   [Aleph V2 archive orders](https://developers.satellogic.com/aleph-v2/api/introduction.html)
   with SKU `ARCIMG-M.NN.NN`, `processing_level=L1C` and
   `parameters.activity_outcome_id` from the V2 ArchiveProductParameters
   schema. The introductory example calls the field `outcome_id`. Spotlite
   reads both spellings in receipts, checks the capture and exact order name
   before creating a new order and never replays an ambiguous submission.
   The three submissions are independent. A later failure leaves earlier
   orders active.
4. **Orders** shows provider IDs and per-capture status. Automatic checks
   run up to 120 times at 30-second intervals plus transfer time. Temporary
   read failures get up to three additional checks after 30, 60 and 120
   seconds. Each run verifies a completed strip once. Manually resuming
   starts a new verification pass. Spotlite checks
   each order and waits for all of its matching deliverables to reach
   `DELIVERED`. A closed order alone is insufficient. **Pause checks** stops
   future polls. It does not cancel an order or interrupt an active download.
   Use **Check orders and stage** to resume after a pause, error or restart.
5. If a POST response is lost, check Aleph for the named order
   `Spotlite L1C <outcome UUID>` and resume checks. Spotlite saves receipt
   intent before transmitting and never repeats an ambiguous POST. Do not
   delete the receipt database to force a retry. A definitive request rejection
   such as HTTP 400, 403 or 422 stops the batch. Correct the request or
   contract issue and review again before initiating another submission. If no matching order appears,
   confirm the outcome with the provider. After resolving an interrupted batch,
   review the original selection to submit any remaining unsubmitted strips.

The screen reports catalogue cloud estimates. Inspect previews for haze,
shadows and local defects before export. Footprints and reported GSD do not
guarantee usable pixels everywhere.

## Use existing files

- For real L1C files, put exactly three `<outcome UUID>.zip` files or three
  expanded `<outcome UUID>/` directories in `runtime/lab/l1c/inbox/`.
  Select **Load local strips**. Keep complete provider packages, including
  per-frame STAC metadata, analytic GeoTIFFs, RPCs and available cloud masks.
  The import performs no archive searches or orders. See [delivery validation](l1c-delivery.md).
- **Open diagnostic mosaic** processes the existing three cached Quickview
  windows. It exercises the cutline editor and export without ordering or
  RPC processing. These L1B chips do not establish full-strip eligibility.
  A standalone offline HTML preview cannot run jobs.

## Check image alignment before ordering

Use **Archive explorer** to look up each of the three outcomes in the full
resolution Quickview-visual collection. Read one overlapping window from
the same 2 km grid cell on every date. Choose the same ground area, adjusting
pixel coordinates for each product GSD. Each chip must be at least 160 pixels
per side and at most four megapixels.

When all three are cached, **Review 3 of 3 strips** offers **Register & blend
windows**. The middle UTC date is the fixed reference. The other images are
reprojected onto that grid, then aligned using local tie points and a robust
affine fit. If that fit is unreliable, Spotlite tests a translation. If
neither estimate passes the overlap and correlation checks, processing stops.
The preview shows before and after correlations. The report preserves the
transforms, input IDs and hashes. You can edit cutlines and export a
three-band, 8-bit GeoTIFF without submitting an order.

This rehearsal uses the overlapping Quickview windows on the reference grid.
Select **Find strips** to return to the whole-strip ordering workflow.

## Project and blend

1. For a staged archive batch, **Download public terrain** retrieves [public
   Copernicus surface heights and the EGM2008 correction](l1c-terrain.md).
   The public services can see the requested one-degree tile names. No
   Satellogic credentials, exact coordinates or image pixels are sent.
   You can also put a WGS84 ellipsoidal-height GeoTIFF in
   `runtime/lab/l1c/dem/` and refresh the DEM list. It must cover every anchor frame. For flat terrain,
   you may enter a known constant ellipsoidal height in metres instead.
   Orthometric elevations require conversion first. Choose the output spacing
   (default 0.8 m) and **Prepare common grid**. A smaller pixel size does
   not increase optical resolution. See [RPC processing](l1c-ortho.md).
2. In **Mosaic**, select A, B or C. Click at least three vertices to keep the
   area inside that polygon. Drag vertices, insert a point on an edge or
   select a point and press Delete. **Clear cutline** restores the entire
   source. Each polygon applies to all frames in its strip. The export report
   stores both normalized editor coordinates and WGS84 polygons.
3. Start with automatic seams and 32 pixels of feathering. Adjust color
   balancing or gamma, then **Build mosaic**. Examine coverage and overlap,
   especially around edits. First-valid compositing follows source order.
   Median combines dates and can remove moving objects. The automatic seam
   planner uses a reduced graph, so check small features at full resolution.
   See [blend methods and tradeoffs](l1c-blending.md).
4. **Output** provides a georeferenced, three-band RGB uint8 GeoTIFF with an
   internal mask, a valid-strip count GeoTIFF and a JSON report. Counts run
   from zero for gaps to three where all strips remain usable. The RGB mosaic
   is a display product. Preserve the original measurements for analysis.

For a Quickview window rehearsal, choose **Save offline comparison** after
building the mosaic. The HTML file includes display images, capture dates,
alignment metrics and cutlines. Open it locally to swipe or blink between
the dates before and after registration. The file works without the Lab or
an internet connection. It omits credentials, outcome IDs and geotags.
Keep it private because it still contains imagery.

## Finish a staged batch in Terminal

Run this from the checkout with the three outcome IDs in the order shown in
the Lab. It uses the contract from the local `.env`. It cannot place orders.
Leave the Lab idle while processing and restart it afterwards to see the export.

```sh
.venv/bin/python -m spotlite.lab.finish_l1c --download-terrain OUTCOME_A OUTCOME_B OUTCOME_C
```

The flag allows public elevation downloads from Copernicus GLO-30 on AWS and
the PROJ EGM2008 grid. These requests disclose the regional terrain tile to the
data host. No imagery or Satellogic credentials go to those services. To use
a local WGS84 ellipsoidal DEM instead, put it under `runtime/lab/l1c/dem/`
and replace the flag with `--dem filename.tif`.

The command checks the ordered IDs, verifies the local products and RPCs,
orthorectifies onto a 0.8 m grid, balances overlaps, selects automatic seams
and feathers them over 32 pixels. It prints the output path and coverage.
An earlier export stays on disk. Open the mosaic editor to adjust cutlines
and render a new version. Keep the terrain attribution alongside your outputs.

## Local storage and recovery

Keep `runtime/lab/l1c/` private. The session and receipt ledgers are scoped by
contract. The session holds candidate evidence, the active batch and the
latest preview and result. Products remain under `products/`. Projected
frames and exports use separate directories under `outputs/`. A new export
does not overwrite the previous one. One writer runs at a time across Lab
processes. Restart a stale instance after a different instance writes a session.

The strip workspace has a separate 32 GiB soft budget with 2 GiB free-disk
reserve. The per-strip transfer and unpack limits are each at most 8 GiB.
Store exports you want to retain before removing obsolete output directories.
Avoid deleting current source grids, staged products, sessions or receipts.

## Run the offline checks

```sh
python -m unittest discover -s tests
node --test tests/test_l1c_ui.cjs
```

The integration tests exercise a simulated provider, real zipped RPC TIFFs,
order interruption, delayed delivery, restart, terrain correction, clipping
and RGB export. They make no paid requests.
