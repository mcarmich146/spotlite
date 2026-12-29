"""STAC response parsing and safe public metadata."""
from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
import re
from ..errors import APIError

COLLECTIONS = ("quickview-visual-thumb", "quickview-visual", "l1d-sr")
_ID = re.compile(r"[A-Za-z0-9_.:+~-]{1,512}\Z")


def identifier(value):
    if not isinstance(value, str) or not _ID.fullmatch(value) or value in {".", ".."}:
        raise APIError("Invalid catalogue identifier.")
    return value


def _geometry(value):
    if value is None:
        return None
    if not isinstance(value,dict) or value.get("type") not in {"Polygon","MultiPolygon"}:
        raise APIError("Invalid catalogue footprint.")
    polygons = [value.get("coordinates")] if value["type"]=="Polygon" else value.get("coordinates")
    if not isinstance(polygons,list) or not polygons:
        raise APIError("Invalid catalogue footprint.")
    points=0
    coordinates=[]
    for polygon in polygons:
        if not isinstance(polygon,list) or not polygon:
            raise APIError("Invalid catalogue footprint.")
        rings=[]
        for ring in polygon:
            if not isinstance(ring,list) or len(ring)<4 or ring[0]!=ring[-1]:
                raise APIError("Invalid catalogue footprint ring.")
            parsed=[]
            for pair in ring:
                points+=1
                if (points>200_000 or not isinstance(pair,list) or len(pair)<2
                        or number(pair[0],-180,180) is None or number(pair[1],-90,90) is None):
                    raise APIError("Invalid catalogue footprint coordinate.")
                parsed.append([float(pair[0]),float(pair[1])])
            rings.append(parsed)
        coordinates.append(rings)
    return {"type":value["type"],"coordinates":coordinates[0] if value["type"]=="Polygon" else coordinates}


def timestamp(value, *, end=False):
    try:
        if len(value) == 10:
            value += "T23:59:59.999999Z" if end else "T00:00:00Z"
        d = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if d.tzinfo is None:
            raise ValueError()
        return d.astimezone(timezone.utc)
    except (AttributeError, ValueError, TypeError):
        raise APIError("Expected an ISO 8601 date or timezone-aware timestamp.") from None


def number(value, lo, hi):
    if isinstance(value, (float, int)) and not isinstance(value, bool) and math.isfinite(value) and lo <= value <= hi:
        return float(value)
    return None


def _length_hints(*records):
    """Retain optional strip/capture length evidence, never inferring unspecified units."""
    for record in records:
        for key, value in record.items():
            field = key.rsplit(":", 1)[-1].lower().replace("_", "").replace("-", "")
            match = re.fullmatch(r"(?:strip|capture)length(.*)", field)
            if match:
                scale = {"m": 1, "km": 1000}.get(match.group(1))
                length = number(value, .001, 100_000_000)
                yield length * scale if scale and length else None


@dataclass(frozen=True)
class Item:
    id: str
    outcome_id: str
    collection: str
    datetime: str
    grid: str | None
    gsd: float | None
    cloud_cover: float | None
    sun_elevation: float | None
    valid_pixel: float | None
    geometry: dict | None = field(repr=False)
    bbox: tuple | None = None
    _assets: dict = field(default_factory=dict, repr=False, compare=False)
    _lengths_m: tuple = field(default=(), repr=False)

    @classmethod
    def parse(cls, row, collection, outcome=None):
        try:
            p = row["properties"]
            rid, oid = identifier(row["id"]), identifier(p["satl:outcome_id"])
            if row["collection"] != collection or (outcome is not None and oid != outcome):
                raise APIError("Catalogue returned an unexpected collection or outcome.")
            bbox = row.get("bbox")
            if not isinstance(bbox, list) or len(bbox) != 4 or any(number(v, -180, 180) is None for v in bbox):
                bbox = None
            assets = row.get("assets", {})
            if not isinstance(assets, dict):
                raise TypeError()
            geometry = _geometry(row.get("geometry"))
            return cls(rid, oid, collection, timestamp(p["datetime"]).isoformat(),
                       p.get("grid:code") if isinstance(p.get("grid:code"), str) else None,
                       number(p.get("gsd"), .001, 10000), number(p.get("eo:cloud_cover"), 0, 100),
                       number(p.get("view:sun_elevation", p.get("satl:sun_elevation")), -90, 90),
                       number(p.get("satl:valid_pixel"), 0, 100), geometry, tuple(bbox) if bbox else None,
                       assets, tuple(_length_hints(row, p)))
        except (KeyError, TypeError, AttributeError):
            raise APIError("Malformed catalogue item.") from None

    def metadata(self):
        # Never use dataclasses.asdict(self) on this object: assets can carry signatures.
        return {k: getattr(self, k) for k in ("id", "outcome_id", "collection", "datetime", "grid",
                "gsd", "cloud_cover", "sun_elevation", "valid_pixel", "geometry", "bbox")}

    def feature(self):
        props = self.metadata()
        return {"type": "Feature", "id": self.id, "geometry": props.pop("geometry"), "properties": props}
