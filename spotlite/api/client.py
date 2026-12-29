"""Supported Satellogic archive and order operations (fixed endpoints)."""
from collections.abc import Iterable
import json
from pathlib import Path
from urllib.parse import quote, urlsplit, urljoin, parse_qsl
from .catalog import COLLECTIONS, Item, identifier, timestamp, number
from .transport import Transport, API
from ..config import Settings
from ..errors import APIError, IncompleteSearch

_SEARCH = "/v2/archive/search"
_LEGACY = "/archive/stac/search"
_CONSTRAINTS = {"collections", "filter", "filter-lang", "bbox", "intersects", "datetime",
                "ids", "query", "sortby"}


def _page_counts(result, expected):
    """Check optional STAC counts even when only the first page declares them."""
    context = result.get("context", {})
    if (not isinstance(context, dict) or "links" not in result
            or result.get("type") != "FeatureCollection"):
        raise IncompleteSearch("Missing catalogue links or malformed page context.")
    for obj, field in ((result, "numberReturned"), (context, "returned")):
        if field in obj and (type(obj[field]) is not int or obj[field] != len(result["features"])):
            raise IncompleteSearch("Catalogue page size disagrees with the returned count.")
    for obj, field in ((result, "numberMatched"), (context, "matched")):
        if field in obj:
            count = obj[field]
            if type(count) is not int or count < 0 or (expected is not None and expected != count):
                raise IncompleteSearch("Inconsistent catalogue match count.")
            expected = count
    return expected


class SatellogicClient:
    def __init__(self, settings=None, *, session=None):
        self.settings = settings or Settings.from_env()
        self._transport = Transport(self.settings, session)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self._transport.close()

    def _pages(self, query, *, contract=None, outcome=None, max_pages=100, path=_SEARCH,
               strict=False, verifying_limit=False):
        if type(max_pages) is not int or not 1 <= max_pages <= 200:
            raise ValueError("max_pages must be 1–200.")
        body, expected = query, None
        pages, items = set(), {}
        for _ in range(max_pages):
            fingerprint = json.dumps(body, sort_keys=True)
            if fingerprint in pages:
                raise IncompleteSearch("Catalogue repeated a pagination cursor.")
            pages.add(fingerprint)
            result = self._transport.api_json("POST", path, contract=contract, json=body)
            if (not isinstance(result, dict) or result.get("error") or result.get("errors")
                    or result.get("type", "FeatureCollection") != "FeatureCollection"
                    or not isinstance(result.get("features"), list)
                    or not isinstance(result.get("links", []), list)):
                raise APIError("Invalid catalogue response; coverage is unknown.")
            if strict:
                expected = _page_counts(result, expected)
            for row in result["features"]:
                item = Item.parse(row, query["collections"][0], outcome)
                if strict and item.id in items:
                    raise IncompleteSearch("Repeated item in a strict catalogue response.")
                if "ids" in query and item.id not in query["ids"]:
                    raise APIError("Catalogue returned a different item.")
                if "datetime" in query:
                    start, end = map(timestamp, query["datetime"].split("/"))
                    if not start <= timestamp(item.datetime) <= end:
                        raise APIError("Catalogue returned a capture outside the requested period.")
                items[item.id] = item
            links = result.get("links", [])
            if any(not isinstance(x, dict) or (strict and not isinstance(x.get("rel"), str))
                   for x in links):
                raise IncompleteSearch("Malformed catalogue links.")
            next_links = [x for x in links if x.get("rel") == "next"]
            if not next_links:
                if strict:
                    context = result.get("context", {})
                    limit = context.get("limit", query["limit"])
                    count = len(result["features"])
                    if result.get("next") or context.get("next"):
                        raise IncompleteSearch("Missing next link for the advertised catalogue cursor.")
                    if expected is not None and expected != len(items):
                        raise IncompleteSearch(f"Catalogue advertised {expected} items and returned {len(items)}.")
                    if expected is None:
                        if count >= query["limit"]:
                            raise IncompleteSearch("Full final page without a count or a next link.")
                        # Some STAC APIs echo the actual number returned in context.limit
                        # for a short final page. Require a second identical full inventory
                        # with different pagination before trusting that ambiguous shape.
                        if type(limit) is not int or limit < 1 or count >= limit:
                            if (outcome is None or not count or limit != count or
                                    context.get("returned", result.get("numberReturned")) != count):
                                raise IncompleteSearch(f"Unverified final page of {count} items.")
                            if not verifying_limit:
                                other = self._pages({**query, "limit": 97}, contract=contract,
                                                    outcome=outcome, max_pages=max_pages, path=path,
                                                    strict=True, verifying_limit=True)
                                if items != {item.id: item for item in other}:
                                    raise IncompleteSearch("Capture changed during independent page verification.")
                return list(items.values())
            cursor = next_links[0].get("body")
            if len(next_links) != 1 or not isinstance(cursor, dict) or not cursor:
                raise IncompleteSearch("Catalogue pagination is incomplete.")
            if any(k in _CONSTRAINTS and v != query.get(k) for k, v in cursor.items()):
                raise IncompleteSearch("Catalogue changed the search constraints.")
            if strict and (cursor.keys() - query.keys() - {"token", "cursor", "page", "offset"}):
                raise IncompleteSearch("Unrecognized whole-capture cursor fields.")
            # Ignore server-provided URL and headers; never re-target an API request.
            body = {**cursor, **query}
        raise IncompleteSearch("Catalogue exceeded page limit; narrow the search or increase max_pages.")

    @staticmethod
    def _collection(collection):
        if collection not in COLLECTIONS:
            raise ValueError("Unknown collection. Choose one of " + ", ".join(COLLECTIONS))
        return collection

    def outcome(self, outcome_id, *, collection="quickview-visual", contract=None, max_pages=100,
                strict=False):
        """Read an entire outcome. Strict mode also rejects uncertain pagination and duplicates."""
        outcome_id = identifier(outcome_id)
        q = {"collections": [self._collection(collection)], "limit": 100, "filter-lang": "cql2-json",
             "filter": {"op": "=", "args": [{"property": "satl:outcome_id"}, outcome_id]}}
        return self._pages(q, contract=contract, outcome=outcome_id, max_pages=max_pages, strict=strict)

    def search(self, *, start, end, bbox=None, geometry=None, collection="quickview-visual-thumb",
               max_cloud=None, max_gsd=None, min_sun_elevation=None, contract=None, max_pages=100,
               strict=False):
        """Return a complete, deduplicated result or raise IncompleteSearch.

        Spatial queries use WGS84; cloud/GSD/sun filters exclude missing metadata.
        Thumbnail GSD must not be used as native image resolution.
        """
        start, end = timestamp(start), timestamp(end, end=True)
        if start > end or (bbox is None) == (geometry is None):
            raise ValueError("Provide an ordered date range and exactly one bbox or GeoJSON geometry.")
        q = {"collections": [self._collection(collection)], "limit": 100,
             "datetime": start.isoformat() + "/" + end.isoformat()}
        if bbox is not None:
            if (len(bbox) != 4 or any(number(v, -180, 180) is None for v in bbox)
                    or not (-90 <= bbox[1] < bbox[3] <= 90 and bbox[0] < bbox[2])):
                raise ValueError("bbox must be west, south, east, north in WGS84.")
            q["bbox"] = list(bbox)
        else:
            from shapely.geometry import shape
            try:
                if len(json.dumps(geometry, allow_nan=False)) > 1_000_000:
                    raise ValueError()
                area = shape(geometry)
                w, s, e, n = area.bounds
                if (area.geom_type not in {"Polygon", "MultiPolygon"} or not area.is_valid
                        or area.is_empty or not (-180 <= w < e <= 180 and -90 <= s < n <= 90)):
                    raise ValueError()
            except (ValueError, TypeError, KeyError):
                raise ValueError("Provide a valid WGS84 Polygon or MultiPolygon.") from None
            q["intersects"] = geometry
        if collection == "quickview-visual-thumb" and max_gsd is not None:
            raise ValueError("Use quickview-visual or l1d-sr to filter product GSD.")
        for v, lo, hi in [(max_cloud, 0, 100), (max_gsd, .001, 10000), (min_sun_elevation, -90, 90)]:
            if v is not None and number(v, lo, hi) is None:
                raise ValueError("Invalid metadata filter.")
        rows = self._pages(q, contract=contract, max_pages=max_pages, strict=strict)
        return [i for i in rows if (max_cloud is None or i.cloud_cover is not None and i.cloud_cover <= max_cloud)
                and (max_gsd is None or i.gsd is not None and i.gsd <= max_gsd)
                and (min_sun_elevation is None or i.sun_elevation is not None and i.sun_elevation >= min_sun_elevation)]

    def item(self, item_id, collection="quickview-visual", *, contract=None):
        rows = self._pages({"collections": [self._collection(collection)], "ids": [identifier(item_id)],
                            "limit": 1}, contract=contract)
        if len(rows) != 1:
            raise APIError("Expected one matching archive item.")
        return rows[0]

    def queryables(self, collection="quickview-visual", *, contract=None):
        return self._transport.api_json("GET", f"/v2/archive/collections/{self._collection(collection)}/queryables",
                                        contract=contract)

    def download_tiles(self, outcome_id, item_ids: Iterable[str], directory, *,
                       collection="quickview-visual", contract=None, max_bytes=8*1024**3):
        """Re-resolve the selection in its contract. No arbitrary URL or filename input."""
        from .delivery import download_selection
        ids = list(dict.fromkeys(identifier(i) for i in item_ids))
        if not ids or len(ids) > 64 or collection == "quickview-visual-thumb":
            raise ValueError("Select 1–64 full-resolution tiles.")
        catalogue = {i.id: i for i in self.outcome(outcome_id, collection=collection, contract=contract)}
        if any(i not in catalogue for i in ids):
            raise APIError("One or more selected tiles do not belong to the requested outcome.")
        return download_selection(self._transport, [catalogue[i] for i in ids], Path(directory),
                                  contract=contract, max_bytes=max_bytes)

    def download_chip(self,outcome_id,item_id,destination,*,collection="quickview-visual",
                      bounds=None,window=None,bounds_crs="EPSG:4326",max_side=1024,
                      contract=None,max_bytes=64*1024**2):
        """Read only bounded COG byte ranges for a verified image selection."""
        from .range_io import remote_chip
        item_id=identifier(item_id)
        matches={i.id:i for i in self.outcome(outcome_id,collection=collection,contract=contract)}
        if item_id not in matches:
            raise APIError("Selected chip item does not belong to the requested outcome.")
        return remote_chip(self._transport,matches[item_id],destination,contract=contract,bounds=bounds,
                           window=window,bounds_crs=bounds_crs,max_side=max_side,max_bytes=max_bytes)

    def download_previews(self, outcome_id, item_ids, directory, *, contract=None, max_bytes=128*1024**2):
        """Fetch selected low-resolution thumbnail GeoTIFFs rather than detail tiles."""
        from .delivery import download_selection
        ids = list(dict.fromkeys(identifier(i) for i in item_ids))
        if not 1 <= len(ids) <= 64:
            raise ValueError("Select 1–64 thumbnail products.")
        catalogue = {i.id:i for i in self.outcome(outcome_id,collection="quickview-visual-thumb",contract=contract)}
        if any(i not in catalogue for i in ids):
            raise APIError("Selected thumbnails do not belong to the outcome.")
        return download_selection(self._transport,[catalogue[i] for i in ids],Path(directory),
                                  contract=contract,max_bytes=max_bytes)

    def _control_pages(self, path, *, contract=None, params=None, result_keys, max_pages=100):
        if type(max_pages) is not int or not 1 <= max_pages <= 200:
            raise ValueError("max_pages must be 1–200.")
        result, seen = [], set()
        check_count = "activity_outcome_id" in (params or {}) or "order_name" in (params or {})
        required = {k: str(v) for k,v in (params or {}).items() if k != "limit"} if check_count else {}
        expected = None
        unique = set()
        def verify_ids(rows):
            if not check_count:
                return
            for row in rows:
                props = row.get("properties", row) if isinstance(row, dict) else {}
                field = "deliverable_id" if path.endswith("/deliverables") else "order_id"
                value = props.get(field) if isinstance(props, dict) else None
                if not isinstance(value, str) or not value.strip() or value in unique:
                    raise IncompleteSearch("Order lookup contains a missing or repeated identifier.")
                unique.add(value)
        for _ in range(max_pages):
            signature = json.dumps(params, sort_keys=True)
            if signature in seen:
                raise IncompleteSearch("Control API repeated a page.")
            seen.add(signature)
            page = self._transport.api_json("GET",path,contract=contract,params=params)
            if isinstance(page,list):
                if check_count and (expected is not None and len(result)+len(page) != expected or
                                    expected is None and len(page) >= 100):
                    raise IncompleteSearch("Order lookup returned an unverified final page.")
                verify_ids(page)
                return result+page
            if not isinstance(page,dict) or page.get("error") or page.get("errors"):
                raise APIError("Invalid control API response.")
            rows=next((page[k] for k in result_keys if k in page),None)
            links=page.get("links",[])
            if not isinstance(rows,list) or not isinstance(links,list) or any(not isinstance(x,dict) for x in links):
                raise APIError("Invalid control API page.")
            if check_count and "count" in page:
                if type(page["count"]) is not int or expected not in (None, page["count"]):
                    raise IncompleteSearch("Order count changed during lookup.")
                expected = page["count"]
            verify_ids(rows)
            result.extend(rows)
            next_links = [x.get("href") for x in links if x.get("rel") == "next"]
            if check_count and (len(next_links) > 1 or any(not isinstance(v, str) or not v for v in next_links)
                                or (next_links and page.get("next") and page["next"] != next_links[0])):
                raise IncompleteSearch("Conflicting order pagination instructions.")
            nxt=page.get("next") or next(iter(next_links), None)
            if not nxt:
                if check_count and expected is None and len(rows) >= 100:
                    raise IncompleteSearch("Order lookup returned an unverified final page.")
                if expected is not None and len(result) != expected:
                    raise IncompleteSearch("Order lookup returned a partial result.")
                return result
            try:
                target=urlsplit(urljoin(API+path,nxt))
                if (target.scheme!="https" or target.netloc!="api.satellogic.com"
                        or target.path.rstrip("/")!=path.rstrip("/") or target.fragment):
                    raise ValueError()
                params=parse_qsl(target.query,keep_blank_values=True,max_num_fields=100)
                if not params:
                    raise ValueError()
                if check_count:
                    if any(key not in {"limit", "offset", "cursor", "page", "token", *required}
                           or key == "limit" and value != "100" for key, value in params):
                        raise IncompleteSearch("Order pagination added a filter or changed the page size.")
                    for name, expected_value in required.items():
                        values = [v for key,v in params if key == name]
                        if not values:
                            params.append((name, expected_value))
                        elif values != [expected_value]:
                            raise IncompleteSearch("Order pagination changed the requested selection.")
                    if len(params) != len(dict(params)):
                        raise IncompleteSearch("Ambiguous order pagination parameters.")
                    query = dict(params)
                    if "offset" in query and query["offset"] != str(len(result)):
                        raise IncompleteSearch("Order pagination skipped or repeated records.")
                    if "limit" not in query:
                        params.append(("limit", "100"))
            except (ValueError,TypeError):
                raise IncompleteSearch("Unexpected control API pagination address.") from None
        raise IncompleteSearch("Control API exceeded page limit.")

    def list_orders(self, *, contract=None, name=None, outcome_id=None, max_pages=100):
        params={"limit":100}
        if name is not None:
            params["order_name"]=name
        if outcome_id is not None:
            params["activity_outcome_id"]=identifier(outcome_id)
        return self._control_pages("/v2/orders",contract=contract,params=params,
                                   result_keys=("features","results","orders"),max_pages=max_pages)

    def orders(self, *, contract=None, params=None):
        """Return a single provider order-list page. Provider-specific options via params."""
        return self._transport.api_json("GET", "/v2/orders", contract=contract, params=params)

    def order(self, order_id, *, contract=None):
        return self._transport.api_json("GET", "/v2/orders/" + quote(identifier(order_id), safe=""), contract=contract)

    def order_events(self, order_id, *, contract=None, max_pages=100):
        return self._control_pages("/v2/orders/" + quote(identifier(order_id), safe="") + "/events", contract=contract,
                                   result_keys=("events","results","features"),max_pages=max_pages)

    def order_captures(self, order_id, *, contract=None):
        return self._transport.api_json("GET", "/v2/orders/" + quote(identifier(order_id), safe="") + "/captures/", contract=contract)

    def deliverables(self, *, contract=None, params=None):
        return self._transport.api_json("GET", "/v2/deliverables", contract=contract, params=params)

    def create_order(self, feature, *, confirm=False, contract=None):
        if confirm is not True:
            raise APIError("Order creation may incur costs; pass confirm=True after reviewing the request.")
        if not isinstance(feature, dict) or not feature:
            raise ValueError("Expected a provider order feature.")
        return self._transport.api_json("POST", "/v2/orders", contract=contract, json=feature, read=False)

    def cancel_order(self, order_id, *, confirm=False, contract=None):
        if confirm is not True:
            raise APIError("Cancellation requires confirm=True.")
        return self._transport.api_json("DELETE", "/v2/orders/" + quote(identifier(order_id), safe=""),
                                        contract=contract, read=False)
