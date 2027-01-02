from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class RequestOptions:
    api_key: str | None = None
    idempotency_key: str | None = None
    timeout_s: float | None = None
    headers: dict[str, str] | None = None


class AttosApiError(Exception):
    def __init__(
        self,
        *,
        status: int,
        code: str,
        message: str,
        body: Any = None,
        reason_code: int | None = None,
        detail_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.body = body
        self.reason_code = reason_code
        self.detail_code = detail_code


TransportCallable = Callable[[str, str, dict[str, str], bytes | None, float], tuple[int, str]]


def _default_urlopen_transport(
    method: str,
    url: str,
    headers: dict[str, str],
    body_bytes: bytes | None,
    timeout_s: float,
) -> tuple[int, str]:
    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, raw
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace") if err.fp is not None else ""
        return err.code, raw


def decode_gateway_response(status: int, parsed: Any) -> Any:
    if 200 <= status < 300:
        return parsed
    obj = parsed if isinstance(parsed, dict) else {}
    raw_reason = obj.get("reason_code")
    if obj.get("error") == "command_rejected" and isinstance(raw_reason, int) and not isinstance(raw_reason, bool):
        reason_code = raw_reason
        raw_detail = obj.get("detail_code")
        detail_code = (
            raw_detail
            if isinstance(raw_detail, int) and not isinstance(raw_detail, bool)
            else 0
        )
        raise AttosApiError(
            status=status,
            code="command_rejected",
            message=f"command_rejected (reason_code={reason_code}, detail_code={detail_code})",
            reason_code=reason_code,
            detail_code=detail_code,
            body=parsed,
        )
    err_code = obj.get("error")
    code = err_code if isinstance(err_code, str) else f"http_{status}"
    err_msg = obj.get("message")
    raw_msg = obj.get("raw")
    if isinstance(err_msg, str):
        message = err_msg
    elif isinstance(raw_msg, str) and len(raw_msg) > 0:
        message = raw_msg
    else:
        message = f"HTTP {status}"
    raise AttosApiError(status=status, code=code, message=message, body=parsed)


class HttpTransport:
    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        timeout_s: float = 10.0,
        transport: TransportCallable | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._default_api_key = api_key
        self._timeout_s = timeout_s
        self._transport = transport or _default_urlopen_transport

    @property
    def timeout_s(self) -> float:
        return self._timeout_s

    def get(self, path: str, opts: RequestOptions | None = None) -> Any:
        return self._request("GET", path, None, opts)

    def post(self, path: str, body: Any, opts: RequestOptions | None = None) -> Any:
        return self._request("POST", path, body, opts)

    def _request(
        self,
        method: str,
        path: str,
        body: Any,
        opts: RequestOptions | None,
    ) -> Any:
        headers: dict[str, str] = {}
        if opts is not None and opts.headers:
            for k, v in opts.headers.items():
                headers[k.lower()] = v
        bearer = opts.api_key if (opts is not None and opts.api_key is not None) else self._default_api_key
        if bearer is not None and len(bearer) > 0:
            headers["authorization"] = f"Bearer {bearer}"
        if opts is not None and opts.idempotency_key is not None:
            headers["idempotency-key"] = opts.idempotency_key

        body_bytes: bytes | None = None
        if method == "POST" and body is not None:
            headers["content-type"] = "application/json"
            body_bytes = json.dumps(body, separators=(",", ":")).encode("utf-8")

        timeout = opts.timeout_s if (opts is not None and opts.timeout_s is not None) else self._timeout_s
        status, text = self._transport(method, f"{self.base_url}{path}", headers, body_bytes, timeout)

        parsed: Any = None
        if len(text) > 0:
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                parsed = {"raw": text}

        return decode_gateway_response(status, parsed)
