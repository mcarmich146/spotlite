"""Only fixed HTTPS provider endpoints receive credentials; never log responses."""
import json
import time
import threading
import requests
from ..errors import APIError, OrderRejected, TransportError

API = "https://api.satellogic.com"
AUTH = "https://auth.platform.satellogic.com/oauth/token"
MAX_JSON = 32 * 1024**2


def _rejected_fields(response):
    """Recognize fixed field labels. Never return provider values, raw errors or request echoes."""
    known = ("activity_outcome_id", "outcome_id", "processing_level", "geometry",
             "coordinates", "sku", "order_name", "project_name", "contract_id")
    data = bytearray()
    try:
        for block in response.iter_content(4096):
            if len(block) + len(data) > 16_384:
                return ()
            data.extend(block)
        body = json.loads(data)
    except (ValueError, TypeError, RecursionError, requests.RequestException):
        return ()
    fields = set()

    def visit(item, depth):
        if depth > 8:
            return
        if isinstance(item, list):
            for part in item:
                visit(part, depth+1)
        elif isinstance(item, dict):
            for key, value in item.items():
                if key in known:
                    fields.add(key)
                elif key in ("loc", "field", "path"):
                    for label in value if isinstance(value, list) else [value]:
                        if isinstance(label, str):
                            fields.update(k for k in label.split(".") if k in known)
                elif key in ("detail", "errors", "error", "properties", "parameters", "validation_errors"):
                    visit(value, depth+1)

    visit(body, 0)
    return tuple(k for k in known if k in fields)


class Transport:
    def __init__(self, settings, session=None, sleep=time.sleep):
        settings.validate_api()
        self.settings = settings
        self.http = session if session is not None else requests.Session()
        self.http.trust_env = False
        self._sleep = sleep
        self._token = ""
        self._expires = 0.
        self._lock = threading.RLock()

    def close(self):
        self.http.close()

    def _send(self, method, url, *, retry=False, **kwargs):
        attempts = 3 if retry else 1
        for i in range(attempts):
            try:
                response = self.http.request(method, url, timeout=(10, 45), allow_redirects=False,
                                             stream=True, **kwargs)
            except requests.RequestException:
                if i + 1 == attempts:
                    raise TransportError("Network request failed.") from None
                self._sleep(2**i)
                continue
            if response.status_code in (429, 502, 503, 504) and i + 1 < attempts:
                delay = response.headers.get("Retry-After", "")
                response.close()
                self._sleep(min(30, int(delay)) if delay.isdigit() and len(delay) <= 5 else 2**i)
                continue
            return response
        raise TransportError("Network request failed.")

    @staticmethod
    def json_response(response, *, order_request=False):
        with response:
            status = response.status_code
            if order_request and status in {400, 422}:
                raise OrderRejected(status, _rejected_fields(response))
            if not 200 <= status < 300:
                raise APIError(f"Provider returned HTTP {status}.", status)
            if status == 204:
                return None
            data = bytearray()
            try:
                for block in response.iter_content(65536):
                    data.extend(block)
                    if len(data) > MAX_JSON:
                        raise APIError("Provider response exceeded size limit.")
                return json.loads(data)
            except requests.RequestException:
                raise TransportError("Network response interrupted.") from None
            except (ValueError, UnicodeError):
                raise APIError("Provider returned invalid or incomplete JSON.") from None

    def headers(self, contract=None, *, refresh=False):
        s = self.settings
        contract = contract if contract is not None else s.contract_id
        if not isinstance(contract, str) or not contract or any(not 32 < ord(c) < 127 for c in contract):
            raise APIError("Invalid contract identifier.")
        if s.auth_mode in {"key_secret", "client_credentials_plain"}:
            value = f"Key,Secret {s.key_id},{s.key_secret}"
        elif s.auth_mode == "bearer":
            value = f"Bearer {s.bearer_token}"
        else:
            with self._lock:
                if refresh or not self._token or time.monotonic() >= self._expires:
                    result = self.json_response(self._send("POST", AUTH, retry=True, json={
                        "grant_type": "client_credentials", "client_id": s.key_id,
                        "client_secret": s.key_secret, "audience": API + "/"}))
                    try:
                        token, ttl = result["access_token"], int(result.get("expires_in", 3600))
                        if not isinstance(token, str) or not token or any(not 32 < ord(c) < 127 for c in token):
                            raise ValueError()
                    except (KeyError, TypeError, ValueError):
                        raise APIError("Malformed authentication response.") from None
                    self._token = token
                    self._expires = time.monotonic() + max(1, min(ttl, 86400) - 60)
                value = "Bearer " + self._token
        return {"authorizationToken": value, "X-Satellogic-Contract-Id": contract}

    def api_json(self, method, path, *, contract=None, read=True, **kwargs):
        # The public SDK constructs these paths itself; no arbitrary URL input.
        if not path.startswith(("/v2/", "/archive/stac/")) or "//" in path or "\\" in path or "?" in path or "#" in path:
            raise APIError("Invalid API path.")
        if any(p in (".", "..") for p in path.split("/")):
            raise APIError("Invalid API path.")
        with self._lock:
            response = self._send(method, API + path, retry=read, headers=self.headers(contract), **kwargs)
            if read and response.status_code == 401 and self.settings.auth_mode == "oauth":
                response.close()
                response = self._send(method, API + path, retry=True, headers=self.headers(contract, refresh=True), **kwargs)
            return self.json_response(response, order_request=method == 'POST' and path == '/v2/orders')
