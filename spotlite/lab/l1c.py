"""Local, resumable L1C workspace. Only the submit action may create orders."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import re
import secrets
from threading import Event, RLock

from ..api.catalog import number
from ..api.client import SatellogicClient
from ..api.l1c_orders import CONFIRMATION, L1COrders, outcome_uuid
from ..errors import APIError, ConfigurationError, ImageryError, SpotliteError, TransportError
from .l1c_mosaic import chip_sources, demo_sources, prepare, render, safe_folder
from .store import write_json
from .l1c_storage import delivery_budget, free_bytes, manifest_version, writer

_POLL_INTERVAL = 30
_POLL_LIMIT = 120
_RESET = {"grid": None, "preview": None, "result": None, "preparation": None}
_EMPTY = dict(mode="archive", candidates=[], selected=[], sources=[], orders=[], batch=[],
              terrain_file=None, total_outcomes=0, truncated=False, overlap_km2=0., scanned=[], screened=0, search_area=None, **_RESET)


def _validate(action, body):
    """Allow only small, typed controls. Order geometry is never a request parameter."""
    def require(ok, message="Invalid L1C controls."):
        if not ok:
            raise ImageryError(message)

    args = {"scan": {"start", "end"}, "search": {"bbox", "start", "end"}, "submit": {"outcomes", "confirmation", "evidence", "access"},
            "terrain": {"download"}, "ortho": {"dem", "height", "resolution"},
            "mosaic": {"preview", "method", "feather_px", "balance", "gamma", "cutlines"},
            "sync": set(), "verify": set(), "pause": set(), "local": set(), "demo": set(), "windows": {"assets"}}
    require(action in args and set(body) == args[action])
    if action == "windows":
        ids = body["assets"]
        require(isinstance(ids, list) and len(ids) == 3 and all(isinstance(i, str) for i in ids)
                and len(set(ids)) == 3, "Select three distinct archive windows.")
    if action == "search":
        box = body["bbox"]
        require(isinstance(box, list) and len(box) == 4 and all(number(x, -180, 180) is not None for x in box))
        require(-90 <= box[1] < box[3] <= 90 and 0 < box[2]-box[0] <= .5 and box[3]-box[1] <= .5,
                "Choose a WGS84 area at most 0.5° wide and high.")
    if action in ("search", "scan"):
        try:
            days = (date.fromisoformat(body["end"]) - date.fromisoformat(body["start"])).days
        except (TypeError, ValueError):
            raise ImageryError("Enter search dates in YYYY-MM-DD format.") from None
        require(0 <= days <= 1096, "Select a period of up to three years.")
    elif action == "submit":
        ids = body["outcomes"]
        require(body["confirmation"] == CONFIRMATION, "Review and confirm these three orders.")
        require(isinstance(ids, list) and len(ids) == 3 and all(isinstance(x, str) for x in ids)
                and len(set(ids)) == 3, "Choose exactly three different outcomes.")
        evidence = body["evidence"]
        require(isinstance(evidence, list) and len(evidence) == 3
                and all(isinstance(h, str) and re.fullmatch("[a-f0-9]{64}", h) for h in evidence),
                "Review all three captures in the latest search.")
    elif action == "terrain":
        require(body["download"] is True, "Confirm public elevation download.")
    elif action == "ortho":
        require(number(body["resolution"], .5, 5) is not None, "Choose a grid spacing of 0.5–5 metres.")
        require((body["dem"] is None and number(body["height"], -1000, 10000) is not None)
                or (body["height"] is None and isinstance(body["dem"], str)),
                "Choose a DEM or a known WGS84 ellipsoidal height.")
    elif action == "mosaic":
        require(body["method"] in ("seam", "first", "median") and type(body["balance"]) is bool
                and type(body["feather_px"]) is int and 0 <= body["feather_px"] <= 256
                and number(body["gamma"], .1, 5) is not None, "Invalid blend settings.")


class L1CWorkspace:
    """One background operation at a time, with persisted evidence and named artifacts."""

    def __init__(self, store, settings):
        self.store = store
        self.settings = settings
        self._launch_key = secrets.token_hex(32)
        self.root = safe_folder(store.root, "l1c")
        self.outputs = safe_folder(self.root, "outputs")
        self.inbox = safe_folder(self.root, "inbox")
        self.dem = safe_folder(self.root, "dem")
        self.scope = sha256(settings.contract_id.encode()).hexdigest()
        self.state_file = self.root / f"session-{self.scope}.json"
        self.model = deepcopy(_EMPTY)
        self.revision = manifest_version(self.state_file)
        if self.revision:
            try:
                record = json.loads(self.state_file.read_text())
                self.model.update({k: record[k] for k in _EMPTY if k in record})
            except (TypeError, ValueError, KeyError):
                raise ImageryError("Cannot read the local L1C session.") from None
        self.lock = RLock()
        self.stop = Event()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="l1c")
        self.busy = self.polling = self.closing = False
        self.operation = None
        self.progress = ""
        self.error = None
        try:
            settings.validate_api()
            self.configured = True
        except ConfigurationError:
            self.configured = False

    def start_demo_search(self):
        """Explicit launcher option. Discovery and resuming checks never submit an order."""
        if not self.configured:
            self.error = "Set Satellogic credentials and a default contract for live discovery."
            return
        if self.model["orders"]:
            if any(o["status"] not in {"failed", "staged"} for o in self.model["orders"]):
                self.start("sync", {})
            return
        if self.model["mode"] == "local":
            return
        if len(self.model["selected"]) == 3:
            self.start("verify", {})
            return
        today = datetime.now(timezone.utc).date()
        self.start("scan", dict(start=(today-timedelta(days=730)).isoformat(), end=today.isoformat()))

    def close(self):
        with self.lock:
            self.closing = True
            self.stop.set()
        self.executor.shutdown(wait=False, cancel_futures=True)

    def _dems(self):
        if self.dem.resolve() != self.dem:
            raise ImageryError("Invalid terrain directory.")
        return sorted(p.name for p in self.dem.iterdir() if p.suffix.lower() in (".tif", ".tiff")
                      and not p.name.startswith(".") and not p.is_symlink() and p.is_file())

    def state(self):
        with self.lock:
            model = {k: v for k, v in self.model.items() if k not in ("batch", "grid")}
            return deepcopy(dict(model, launch_id=self._launch_key[:12],
                                 contract_ref=self.scope[:8] if self.configured else None, can_scan=True, can_fetch_terrain=True, can_register_chips=True, operation=self.operation, configured=self.configured,
                                 busy=self.busy, polling=self.polling,
                                 progress=self.progress, error=self.error, dems=self._dems()))

    def _save(self, **changes):
        with self.lock:
            model = {**self.model, **changes}
            write_json(self.state_file, model)
            self.revision = manifest_version(self.state_file)
            self.model = model

    def _progress(self, message):
        with self.lock:
            self.progress = message

    def _reviewed(self, ids):
        from ..api.strips import validate_trio
        by_id = {r["outcome_id"]: r for r in self.model["candidates"]}
        if not all(oid in by_id for oid in ids):
            raise APIError("Review outcomes from the current search before submitting.")
        rows = [by_id[oid] for oid in ids]
        try:
            validate_trio(rows)
        except ValueError as exc:
            raise APIError(str(exc)) from None
        return rows

    def start(self, action, body):
        _validate(action, body)
        with self.lock:
            if action == "pause":
                if self.polling:
                    self.stop.set()
                return self.state()
            if self.busy or self.closing:
                raise ImageryError("An L1C operation is already running.")
            if action in ("search", "scan", "submit", "sync", "verify"):
                self.settings.validate_api()
            if action == "verify" and (len(self.model["selected"]) != 3 or self.model["orders"]):
                raise ImageryError("Select three unsubmitted strips before verification.")
            if action in ("search", "scan"):
                statuses = {x["status"] for x in self.model["orders"]}
                if ("unconfirmed" in statuses or
                        "unsubmitted" in statuses and statuses - {"unsubmitted", "failed", "staged"}):
                    raise APIError("Resolve the interrupted batch before starting a fresh search.")
            if action == "submit":
                access = body.get("access")
                if (not isinstance(access, str) or not re.fullmatch("[a-f0-9]{64}", access)
                        or not secrets.compare_digest(access, self._launch_key)):
                    raise APIError("Open this Lab’s private launch file and review the contract again.")
                body = {k: v for k, v in body.items() if k != "access"}
                rows = self._reviewed(body["outcomes"])
                if [r["evidence_sha256"] for r in rows] != body["evidence"]:
                    raise APIError("Capture metadata changed. Refresh the selection before ordering.")
            if action == "sync" and not self.model["batch"]:
                raise ImageryError("There are no orders to check.")
            if action == "terrain" and (self.model["mode"] != "archive" or len(self.model["sources"]) != 3
                                        or len(self.model["batch"]) != 3):
                raise ImageryError("Stage three archive strips before requesting terrain.")
            if action == "ortho" and body["dem"] is not None and body["dem"] not in self._dems():
                raise ImageryError("Choose a local DEM from the list.")
            self.stop.clear()
            self.busy, self.error, self.progress = True, None, "Starting…"
            self.operation = action
            self.executor.submit(self._run, action, body)
            return self.state()

    def _run(self, action, body):
        try:
            with writer(self.root):
                if self.revision != manifest_version(self.state_file):
                    raise ImageryError("Another Lab updated this workspace. Restart this Lab before continuing.")
                self._execute(action, body)
        except Exception as exc:
            message = "L1C operation failed. Check local inputs and available disk space."
            if isinstance(exc, SpotliteError):
                message = str(exc)[:400]
            elif isinstance(exc, ValueError):
                message = "Invalid capture selection or processing settings. Review all three strips."
            with self.lock:
                self.error, self.progress = message, ""
        finally:
            with self.lock:
                self.busy = self.polling = False
                self.operation = None

    def _execute(self, action, body):
        if action in ("search", "scan", "submit", "sync", "verify"):
            with SatellogicClient(self.settings) as client:
                if action == "verify":
                    from ..api.strips import inspect_strip, validate_trio
                    fresh = {}
                    for oid in self.model["selected"]:
                        self._progress(f"Verifying complete Quickview capture {len(fresh)+1} of 3…")
                        fresh[oid] = inspect_strip(client, oid)
                    updated = [fresh.get(row["outcome_id"], row) for row in self.model["candidates"]]
                    try:
                        overlap = validate_trio(list(fresh.values()))
                    except ValueError:
                        self._save(candidates=updated, selected=[], overlap_km2=0.)
                        raise APIError("The saved trio failed live verification. Review each capture below.") from None
                    self._save(candidates=updated, overlap_km2=overlap)
                    self._progress("All three strips reverified. No orders submitted.")
                elif action in ("search", "scan"):
                    from ..api.strips import discover_demo, discover_strips
                    if action == "scan":
                        result = discover_demo(client, **body, progress=self._progress)
                    else:
                        result = discover_strips(client, **body, progress=self._progress)
                        result.update(scanned=[], search_area=dict(label="Search area", **body))
                    self._save(**result)
                    self._progress(f"Inspected {len(result['candidates'])} complete captures.")
                else:
                    orders = L1COrders(client, self.root)
                    if action == "submit":
                        self._submit(orders, body)
                    self._sync(orders)
        elif action == "windows":
            sources = chip_sources(self.store, body["assets"], self.model["candidates"])
            self._reviewed([src["outcome"] for src in sources])
            result = prepare(self.outputs, sources, self._progress, store=self.store, register=True)
            self._save(sources=sources, mode="windows", **result)
            self._progress("Registered Quickview rehearsal ready for cutlines.")
        elif action == "demo":
            sources = demo_sources(self.store)
            result = prepare(self.outputs, sources, self._progress, store=self.store)
            self._save(sources=sources, mode="demo", **result)
            self._progress("L1B rehearsal ready for cutline editing.")
        elif action == "local":
            self._local()
        elif action == "terrain":
            self._terrain()
        elif action == "ortho":
            self._ortho(body)
        elif action == "mosaic":
            result = render(self.outputs, self.model, self.store, body, self._progress)
            self._save(result=result)
            self._progress("Three-band 8-bit GeoTIFF verified.")

    def _order(self, record):
        rows = [record if x["outcome"] == record["outcome"] else x for x in self.model["orders"]]
        self._save(orders=rows)

    def _submit(self, orders, body):
        self._progress("Rechecking complete captures and existing L1C orders…")
        rows = self._reviewed(body["outcomes"])
        previous = self.model["orders"]
        if (any(r["status"] not in {"staged", "failed", "unsubmitted"} for r in previous)
                and {r["outcome"] for r in previous} != set(body["outcomes"])):
            raise APIError("Resume the current batch before starting a different one.")
        def begin():
            from ..api.strips import validate_trio
            records = {x["outcome"]: x for x in previous}
            initial = [records.get(oid, dict(outcome=oid, order_id=None, status="unsubmitted", frames=0,
                                             detail="No submission attempted yet.")) for oid in body["outcomes"]]
            self._save(mode="archive", batch=rows, terrain_file=None, sources=[], selected=body["outcomes"],
                       overlap_km2=validate_trio(rows), orders=initial, **_RESET)

        orders.submit(rows, confirmation=body["confirmation"], update=self._order, on_reviewed=begin,
                      stopped=self.stop.is_set)

    def _product(self, oid, mode):
        products = safe_folder(self.root, "products")
        scope = safe_folder(products, "local" if mode == "local" else self.scope)
        return scope / outcome_uuid(oid)

    def _sync(self, orders):
        with self.lock:
            self.polling = True
        batch = self.model["batch"]
        verified, failures = set(), {}
        for n in range(_POLL_LIMIT):
            self._progress(f"Checking order status and staging available products · pass {n+1}")
            errors, retry = [], 0
            for row in batch:
                if self.stop.is_set():
                    break
                oid = row["outcome_id"]
                if oid in verified:
                    continue
                dest = self._product(oid, "archive")
                try:
                    result = orders.check(row, dest, max_bytes=delivery_budget(self.root))
                    self._order(result)
                    failures.pop(oid, None)
                    if result["status"] in {"staged", "failed", "unsubmitted"}:
                        verified.add(oid)
                except SpotliteError as exc:
                    record = next(x for x in self.model["orders"] if x["outcome"] == row["outcome_id"])
                    self._order({**record, "detail": str(exc)[:200]})
                    transient = (isinstance(exc, TransportError) or
                                 isinstance(exc, APIError) and exc.status in {408, 429, 500, 502, 503, 504})
                    failures[oid] = failures.get(oid, 0) + 1
                    if transient and failures[oid] <= 3 and n+1 < _POLL_LIMIT:
                        retry = max(retry, failures[oid])
                    else:
                        errors.append(exc)
            if self.stop.is_set():
                self._progress("Checks paused. Existing orders remain active.")
                return
            if errors:
                raise errors[0]
            records = self.model["orders"]
            if not retry and all(r["status"] == "staged" for r in records):
                sources = [{"id": r["outcome"], "order_id": r["order_id"], "label": f"Strip {i+1}",
                            "frames": r["frames"], "capture": b["capture"]}
                           for i, (r, b) in enumerate(zip(records, batch))]
                if self.model["mode"] != "archive" or sources != self.model["sources"]:
                    self._save(mode="archive", sources=sources, **_RESET)
                self._progress("Three L1C strips staged and verified.")
                return
            if not retry and all(r["status"] in ("staged", "failed", "unsubmitted") for r in records):
                raise APIError("Incomplete batch. Review the orders before continuing.")
            if n+1 < _POLL_LIMIT:
                delay = _POLL_INTERVAL * 2**max(0, retry-1)
                cause = "Temporary read failure." if retry else "Waiting for processing."
                self._progress(f"{cause} Next check in {delay} seconds.")
                if self.stop.wait(delay):
                    self._progress("Checks paused. Existing orders remain active.")
                    return
        self._progress("Automatic checks ended. Resume to check pending deliveries.")

    def _local(self):
        from ..api.l1c_delivery import stage_local
        sources = []
        if self.inbox.resolve() != self.inbox:
            raise ImageryError("Invalid L1C inbox.")
        packages = sorted(p for p in self.inbox.iterdir() if not p.name.startswith("."))
        if len(packages) != 3 or any(p.is_symlink() for p in packages):
            raise ImageryError("Add exactly three outcome UUID folders or UUID.zip packages to the L1C inbox.")
        try:
            ids = [outcome_uuid(p.name if p.is_dir() else p.stem) for p in packages]
            if len(set(ids)) != 3:
                raise ValueError()
        except ValueError:
            raise ImageryError("Name each package with a distinct outcome UUID.") from None
        for i, (oid, path) in enumerate(zip(ids, packages)):
            self._progress(f"Validating L1C product {i+1} of 3…")
            frames = stage_local(path, oid, self._product(oid, "local"), max_bytes=delivery_budget(self.root))
            sources.append(dict(id=oid, label=f"Local strip {i+1}", capture=min(f.datetime for f in frames),
                                frames=len(frames)))
        self._save(mode="local", terrain_file=None, sources=sorted(sources, key=lambda s: s["capture"]), **_RESET)
        self._progress("Local L1C strips verified.")

    def _terrain(self):
        """Use only the reviewed full strips. No arbitrary bounds, destination or download URL."""
        from shapely.geometry import shape
        from shapely.ops import unary_union
        from ..imagery.terrain import prepare_terrain
        from ..api.strips import validate_trio
        batch = self.model["batch"]
        validate_trio(batch)
        if {r["outcome_id"] for r in batch} != {s["id"] for s in self.model["sources"]}:
            raise ImageryError("Staged strip IDs do not match the reviewed order.")
        bounds = unary_union([shape(c["geometry"]) for c in batch]).bounds
        token = sha256(json.dumps(bounds).encode()).hexdigest()[:16]
        target = self.dem / f"glo30-wgs84-{token}.tif"
        if target.resolve() != target or target.is_symlink():
            raise ImageryError("Invalid terrain destination.")
        if not target.exists():
            if free_bytes(self.root) < 400 * 1024**2:
                raise ImageryError("Free at least 400 MiB of L1C workspace for terrain preparation.")
            self._progress("Downloading Copernicus GLO-30 and converting EGM2008 to WGS84 heights…")
            prepare_terrain(bounds, target, margin_m=3500, download=True)
        self._save(terrain_file=target.name)
        self._progress("Ellipsoidal terrain ready. Review the grid spacing before processing.")

    def _ortho(self, body):
        from ..api.l1c_delivery import load_staged
        mode, sources = self.model["mode"], self.model["sources"]
        if mode not in ("archive", "local") or len(sources) != 3:
            raise ImageryError("Stage three L1C products before orthorectification.")
        self._progress("Verifying staged L1C frames and RPCs…")
        strips = [load_staged(self._product(src["id"], mode), src["id"], order_id=src.get("order_id"))
                  for src in sources]
        terrain = {"height_m": body["height"], "dem": None}
        if body["dem"] is not None:
            if body["dem"] not in self._dems():
                raise ImageryError("Cannot find the selected DEM.")
            terrain["dem"] = self.dem / body["dem"]
        result = prepare(self.outputs, sources, self._progress, strips=strips, terrain=terrain,
                         resolution=body["resolution"])
        self._save(**result)
        self._progress("Shared ground grid ready for cutline editing.")

    def file(self, token, name):
        if (not re.fullmatch("[a-f0-9]{32}", token)
                or not re.fullmatch(r"(?:strip-[012]|overview|mosaic)\.png|(?:mosaic|support)\.tif|report\.json|review\.html", name)):
            raise ImageryError("Unknown mosaic artifact.")
        path = self.outputs / token / name
        if path.resolve() != path or not path.is_file():
            raise ImageryError("Missing mosaic artifact.")
        return path


def install_l1c(app, store, settings):
    from fastapi.responses import FileResponse
    workspace = L1CWorkspace(store, settings)
    app.state.l1c = workspace

    @app.get("/api/l1c/state")
    def current():
        return workspace.state()

    @app.post("/api/l1c/{action}")
    def start(action: str, body: dict):
        return workspace.start(action, body)

    @app.get("/api/l1c/files/{token}/{name}")
    def artifact(token: str, name: str):
        path = workspace.file(token, name)
        return FileResponse(path, filename=name if path.suffix != ".png" else None)

    return workspace
