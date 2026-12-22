"""HTTP restricted to the loopback port-forwards established by Lab."""
import json
import urllib.error
import urllib.parse
import urllib.request

from .infrastructure import LabError


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def get_json(base: str, path: str, params: dict | None = None,
             payload: dict | None = None, timeout: float = 5) -> dict:
    parsed = urllib.parse.urlsplit(base)
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port
            or parsed.username or parsed.password or parsed.path or parsed.query
            or parsed.fragment or not path.startswith("/") or path.startswith("//")):
        raise LabError("HTTP telemetry target must be a local verified port-forward")
    url = base + path + ("?" + urllib.parse.urlencode(params) if params else "")
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(url, data=data,
                                     headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(request, timeout=timeout) as response:
            body = response.read(16 * 1024 * 1024 + 1)
        if len(body) > 16 * 1024 * 1024:
            raise LabError("HTTP response exceeds limit")
        payload = json.loads(body)
        if not isinstance(payload, dict):
            raise LabError("Expected a JSON object from telemetry endpoint")
        return payload
    except (OSError, ValueError) as exc:
        raise LabError(f"HTTP request failed at {path}") from exc

