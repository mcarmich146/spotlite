"""Whole-strip archive orders. A lost POST response is reconciled, never replayed."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
from uuid import UUID

from .catalog import identifier
from ..errors import APIError, OrderRejected

SKU = "ARCIMG-M.NN.NN"
CONFIRMATION = "ORDER 3 L1C STRIPS"
_FAILED = {"orderfailed", "orderrejected", "ordercancelled", "ordercanceled",
           "ordercancellationaccepted", "orderexpired", "ordernotdelivered"}


def outcome_uuid(value):
    try:
        if str(UUID(value)) == value:
            return value
    except (ValueError, AttributeError, TypeError):
        pass
    raise ValueError("Expected a canonical capture outcome UUID.")


def _order_name(oid):
    return f"Spotlite L1C {oid}"


def _feature(strip):
    oid = outcome_uuid(strip["outcome_id"])
    return {"type": "Feature", "geometry": strip["geometry"], "properties": {
        "order_name": _order_name(oid), "sku": SKU,
        "parameters": {"processing_level": "L1C", "activity_outcome_id": oid}}}


def _properties(row):
    if not isinstance(row, dict) or row.get("error") or row.get("errors"):
        raise APIError("Invalid order response.")
    props = row.get("properties", row)
    if not isinstance(props, dict) or not isinstance(props.get("parameters"), dict):
        raise APIError("Order metadata is incomplete.")
    return props


def _level(params):
    level = params.get("processing_level")
    return level.strip().upper() if isinstance(level, str) else None


def _verify(row, oid, contract, order_id=None, footprint=None):
    props = _properties(row)
    params = props["parameters"]
    ids = {params[k] for k in ("outcome_id", "activity_outcome_id") if k in params}
    if (props.get("contract_id", contract) != contract or props.get("sku") != SKU
            or _level(params) != "L1C" or ids != {oid}):
        raise APIError("The returned L1C order does not match the contract or capture.")
    key = identifier(props.get("order_id"))
    if order_id is not None and key != order_id:
        raise APIError("The order ID changed during processing.")
    if footprint is not None:
        from shapely.geometry import shape
        try:
            requested = shape(footprint)
            actual = shape(row["geometry"])
            # Allow only rounding at the order API boundary, never a cropped AOI.
            if not actual.is_valid or not actual.buffer(1e-7).covers(requested):
                raise ValueError()
        except (KeyError, ValueError, TypeError, AttributeError):
            raise APIError("Existing L1C order lacks verified full-strip coverage. Review it in Aleph.") from None
    return key


def _status(row):
    p = _properties(row)
    event = p.get("latest_event") or {}
    event_type = str(event.get("type", "") if isinstance(event, dict) else event).lower()
    status = str(p.get("status", "")).lower()
    if event_type in _FAILED or status in {"failed", "canceled", "cancelled", "rejected", "expired"}:
        return "failed"
    if status in {"closed", "completed", "delivered", "fulfilled"}:
        return "closed"
    if status in {"in_progress", "processing", "active", "received", "pending", "accepted", "queued"}:
        return status
    raise APIError("Unrecognized L1C order status. Check Aleph before continuing.")


class L1COrders:
    """One durable receipt per contract and capture, shared by all Lab processes."""

    def __init__(self, client, directory, *, contract=None):
        self.client = client
        self.contract = contract or client.settings.contract_id
        self.scope = sha256(self.contract.encode()).hexdigest()
        root = Path(directory).absolute()
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if root.is_symlink():
            raise APIError("Use private local storage for L1C receipts.")
        self.path = root.resolve() / "receipts.sqlite"
        if self.path.resolve() != self.path or self.path.is_symlink():
            raise APIError("Use private local storage for L1C receipts.")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS receipts (
                       scope TEXT NOT NULL, outcome TEXT NOT NULL, order_id TEXT,
                       created TEXT DEFAULT CURRENT_TIMESTAMP,
                       PRIMARY KEY (scope, outcome), UNIQUE (scope, order_id))""")

    def _receipt(self, oid):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT order_id FROM receipts WHERE scope=? AND outcome=?",
                              (self.scope, oid)).fetchone()

    def _remember(self, oid, order_id):
        with closing(sqlite3.connect(self.path)) as db, db:
            try:
                db.execute("""INSERT INTO receipts (scope,outcome,order_id) VALUES(?,?,?)
                           ON CONFLICT(scope,outcome) DO UPDATE SET order_id=excluded.order_id
                           WHERE receipts.order_id IS NULL AND excluded.order_id IS NOT NULL""",
                           (self.scope, oid, order_id))
                if db.execute("SELECT changes()").fetchone()[0] != 1:
                    raise APIError("This order already has a receipt. Resume status checks.")
            except sqlite3.IntegrityError:
                raise APIError("L1C receipt conflict. Check provider orders.") from None

    def _lookup(self, oid, footprint):
        receipt = self._receipt(oid)
        if receipt and receipt[0]:
            row = self.client.order(receipt[0], contract=self.contract)
            _verify(row, oid, self.contract, receipt[0], footprint)
            return row
        rows = self.client.list_orders(contract=self.contract, outcome_id=oid)
        matches = []
        for row in rows:
            props = _properties(row)
            params = props["parameters"]
            level = _level(params)
            if not props.get("sku"):
                raise APIError("An existing order is missing its product identifier.")
            if props["sku"] != SKU:
                if level == "L1C":
                    raise APIError("Another order may already supply this L1C capture. Check Aleph.")
                continue
            if level not in {"L1A", "L1B", "L1C", "L2A", "L2B"}:
                raise APIError("Cannot verify the processing level of an existing archive order.")
            if level == "L1C":
                _verify(row, oid, self.contract, footprint=footprint)
                matches.append(row)
        # A previous request may be visible by name before it is indexed by
        # capture. Require an exact match and full coverage before reusing it.
        if not matches:
            name = _order_name(oid)
            for row in self.client.list_orders(contract=self.contract, name=name):
                if _properties(row).get("order_name") != name:
                    raise APIError("The provider returned an unrelated order for this name.")
                _verify(row, oid, self.contract, footprint=footprint)
                matches.append(row)
        if len(matches) > 1:
            raise APIError("Multiple L1C orders for this capture. Review the orders in Aleph.")
        if matches:
            self._remember(oid, _properties(matches[0])["order_id"])
            return matches[0]
        if receipt:
            raise APIError("An earlier submission is unconfirmed. Check Aleph and resume checks. No POST was repeated.")
        return None

    def submit(self, reviewed, *, confirmation=None, update=None, on_reviewed=None, stopped=None):
        """Reinspect all three whole captures *before* any potentially billable request."""
        from .strips import inspect_strip, validate_trio
        if confirmation != CONFIRMATION:
            raise APIError("Confirm the three whole-strip orders after reviewing their sizes and costs.")
        validate_trio(reviewed)
        ids = [outcome_uuid(c["outcome_id"]) for c in reviewed]
        fresh = [inspect_strip(self.client, oid, contract=self.contract) for oid in ids]
        validate_trio(fresh)
        for old, new in zip(reviewed, fresh):
            if (new["outcome_id"] != old["outcome_id"] or not new.get("eligible")
                    or not 0 < new["length_km"] <= 13 or not 0 < new["max_gsd"] <= .8
                    or new["cloud_percent"] != 0 or not new.get("evidence_sha256")
                    or old.get("evidence_sha256") != new["evidence_sha256"]):
                raise APIError("Full-strip eligibility changed. Search again and review all three captures.")
        existing = [self._lookup(oid, c["geometry"]) for oid, c in zip(ids, fresh)]
        if any(row and _status(row) == "failed" for row in existing):
            raise APIError("An existing L1C order failed. Check Aleph before any further orders.")
        if on_reviewed:
            on_reviewed()
        results = []
        for oid, strip, row in zip(ids, fresh, existing):
            if row is None:
                if stopped is not None and stopped():
                    raise APIError("Stopped before the next submission. Existing orders remain active.")
                # Commit intent before crossing the network, even across separate processes.
                if update:
                    update({"outcome": oid, "order_id": None, "status": "unconfirmed",
                            "detail": "Awaiting provider confirmation. Do not resubmit.", "frames": 0})
                self._remember(oid, None)
                try:
                    row = self.client.create_order(_feature(strip), contract=self.contract, confirm=True)
                    if isinstance(row, list) and len(row) == 1:
                        row = row[0]
                    if isinstance(row, dict) and row.get("type") == "FeatureCollection":
                        features = row.get("features")
                        if isinstance(features, list) and len(features) == 1:
                            row = features[0]
                    key = _verify(row, oid, self.contract, footprint=strip["geometry"])
                except Exception as exc:
                    # Only a definitive rejection of this request can free the intent.
                    # Timeouts, conflicts, 5xx, and unverified successes remain locked.
                    if isinstance(exc, APIError) and exc.status in {400, 401, 403, 404, 405, 413, 415, 422}:
                        detail = str(exc if isinstance(exc, OrderRejected) else OrderRejected(exc.status))
                        if update:
                            update(dict(outcome=oid, order_id=None, status="failed", detail=detail, frames=0))
                        with closing(sqlite3.connect(self.path)) as db, db:
                            db.execute("DELETE FROM receipts WHERE scope=? AND outcome=? AND order_id IS NULL",
                                       (self.scope, oid))
                        raise APIError(detail, exc.status) from None
                    raise APIError("Order submission could not be confirmed. Check Aleph and resume checks. "
                                   "Spotlite will not automatically repeat the request.") from None
                self._remember(oid, key)
            result = self._summary(oid, row)
            results.append(result)
            if update:
                update(result)
            if result["status"] == "failed":
                raise APIError("Provider rejected an L1C order. Remaining submissions stopped.")
        return results

    @staticmethod
    def _summary(oid, row):
        return {"outcome": oid, "order_id": _properties(row)["order_id"], "status": _status(row),
                "detail": "", "frames": 0}

    def check(self, strip, destination, *, max_bytes=8*1024**3):
        """One read-only pass. Return delivery progress without repeating a submission."""
        from .l1c_delivery import DeliveryPending, stage_order
        oid = outcome_uuid(strip["outcome_id"])
        row = self._lookup(oid, strip["geometry"])
        if row is None:
            return {"outcome": oid, "order_id": None, "status": "unsubmitted", "frames": 0,
                    "detail": "No order found. Review the selection before submitting."}
        result = self._summary(oid, row)
        if result["status"] == "failed":
            result["detail"] = "Order failed or was cancelled. Check Aleph."
        if result["status"] == "closed":
            try:
                frames = stage_order(self.client, result["order_id"], oid, destination,
                                     contract=self.contract, max_bytes=max_bytes)
            except DeliveryPending:
                result.update(status="processing", detail="Waiting for the L1C package.")
            else:
                result.update(status="staged", frames=len(frames), detail="L1C and RPC verified locally.")
        return result
