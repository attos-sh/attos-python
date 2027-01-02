from __future__ import annotations

import json
import random
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from ._generated import StreamServerFrame
from .cache import CustomerStreamCache

MAX_WS_FRAME_BYTES = 256 * 1024
DEFAULT_MAX_IN_FLIGHT_RPCS = 64


class WsDisconnectedError(RuntimeError):
    pass


@dataclass
class _PendingRpc:
    event: threading.Event
    status: int = 0
    body: Any = None
    disconnected: bool = False


def _notify_pending_disconnect(entries: list[_PendingRpc]) -> None:
    for entry in entries:
        entry.disconnected = True
        entry.event.set()


class WebSocketLike(Protocol):
    def send(self, data: str) -> None: ...
    def recv(self, timeout: float | None = None) -> str | bytes: ...
    def close(self) -> None: ...


WebSocketFactory = Callable[[str, dict[str, str]], WebSocketLike]


def _default_ws_factory(url: str, headers: dict[str, str]) -> WebSocketLike:
    from websockets.sync.client import connect

    return connect(url, additional_headers=headers)


class StreamConnection:
    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        cache: CustomerStreamCache,
        ws_factory: WebSocketFactory | None = None,
        reconnect_base_ms: int = 250,
        reconnect_max_ms: int = 30_000,
        jitter_fn: Callable[[], float] | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        trimmed = base_url.rstrip("/")
        if trimmed.startswith("https://"):
            self._ws_base_url = f"wss://{trimmed[len('https://') :]}"
        elif trimmed.startswith("http://"):
            self._ws_base_url = f"ws://{trimmed[len('http://') :]}"
        else:
            self._ws_base_url = trimmed

        self._api_key = api_key
        self._cache = cache
        self._factory = ws_factory or _default_ws_factory
        self._reconnect_base_ms = reconnect_base_ms
        self._reconnect_max_ms = reconnect_max_ms
        self._jitter_fn = jitter_fn or random.random
        self._on_error = on_error

        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._socket: WebSocketLike | None = None
        self._connecting = False
        self._closed = False
        self._reconnect_attempts = 0
        self._reconnect_scheduled = False
        self._rpc_enabled = False
        self._max_in_flight = DEFAULT_MAX_IN_FLIGHT_RPCS
        self._next_req_id = 1
        self._pending: dict[str, _PendingRpc] = {}

    def is_rpc_ready(self) -> bool:
        with self._lock:
            return not self._closed and self._socket is not None and self._rpc_enabled

    def ensure_connected(self) -> None:
        with self._lock:
            if self._closed or self._socket is not None or self._connecting:
                return
            self._connecting = True
        threading.Thread(target=self._dial_and_run, daemon=True, name="attos-ws").start()

    def _dial_and_run(self) -> None:
        query = self._cache.reconnect_query()
        url = f"{self._ws_base_url}/v1/stream?{query}" if query else f"{self._ws_base_url}/v1/stream"
        headers = {"authorization": f"Bearer {self._api_key}"}

        try:
            ws = self._factory(url, headers)
        except Exception as err:
            if self._on_error is not None:
                self._on_error(err)
            with self._lock:
                self._connecting = False
                should_retry = not self._closed
            if should_retry:
                self._schedule_reconnect()
            return

        with self._lock:
            self._connecting = False
            if self._closed:
                should_close = True
            else:
                self._socket = ws
                self._reconnect_attempts = 0
                should_close = False

        if should_close:
            try:
                ws.close()
            except Exception:
                pass
            return

        watched = self._cache.watched_ids()
        if watched:
            self.send_subscribe(watched)

        try:
            while not self._stop_event.is_set():
                with self._lock:
                    if self._socket is not ws:
                        return
                try:
                    raw = ws.recv()
                except Exception:
                    break
                if isinstance(raw, bytes):
                    continue
                self.handle_text_frame(ws, raw)
        finally:
            should_retry = False
            pending_entries: list[_PendingRpc] = []
            with self._lock:
                if self._socket is ws:
                    self._socket = None
                    pending_entries = self._drain_pending_locked()
                    self._cache.mark_disconnected()
                    should_retry = not self._closed
            _notify_pending_disconnect(pending_entries)
            try:
                ws.close()
            except Exception:
                pass
            if should_retry:
                self._schedule_reconnect()

    def handle_text_frame(self, ws: WebSocketLike, data: str) -> None:
        with self._lock:
            if self._socket is not ws:
                return
        try:
            frame: StreamServerFrame = json.loads(data)
        except Exception as err:
            if self._on_error is not None:
                self._on_error(err)
            return

        ftype = frame.get("type")
        if ftype == "response":
            req_id = frame.get("id")
            if isinstance(req_id, str):
                with self._lock:
                    if self._socket is not ws:
                        return
                    entry = self._pending.pop(req_id, None)
                if entry is not None:
                    raw_status = frame.get("status")
                    entry.status = (
                        raw_status
                        if isinstance(raw_status, int) and not isinstance(raw_status, bool)
                        else 500
                    )
                    entry.body = frame.get("body")
                    entry.event.set()
            return

        if ftype == "hello":
            max_inflight = frame.get("max_in_flight_requests")
            with self._lock:
                if self._socket is not ws:
                    return
                self._rpc_enabled = frame.get("rpc_enabled") is True
                if isinstance(max_inflight, int) and not isinstance(max_inflight, bool) and max_inflight > 0:
                    self._max_in_flight = max_inflight
                else:
                    self._max_in_flight = DEFAULT_MAX_IN_FLIGHT_RPCS

        self._cache.apply_server_frame(frame)
        if self._cache.is_connected() and ftype in ("resync_required", "catalog_changed"):
            watched = self._cache.watched_ids()
            if watched:
                self.send_subscribe(watched)

    def _can_dispatch_rpc_locked(self) -> bool:
        return (
            not self._closed
            and self._socket is not None
            and self._rpc_enabled
            and len(self._pending) < self._max_in_flight
        )

    def _drain_pending_locked(self) -> list[_PendingRpc]:
        self._rpc_enabled = False
        if not self._pending:
            return []
        entries = list(self._pending.values())
        self._pending.clear()
        return entries

    def send_request(
        self,
        path: str,
        body: Any,
        *,
        idempotency_key: str | None = None,
        timeout_s: float = 10.0,
    ) -> tuple[int, Any] | None:
        with self._lock:
            if not self._can_dispatch_rpc_locked():
                return None
            req_id = f"r_{self._next_req_id}"
            self._next_req_id += 1

        payload: dict[str, Any] = {
            "type": "request",
            "id": req_id,
            "path": path,
            "body": body if body is not None else {},
        }
        if idempotency_key is not None:
            payload["idempotency_key"] = idempotency_key
        encoded = json.dumps(payload, separators=(",", ":"))
        if len(encoded.encode("utf-8")) > MAX_WS_FRAME_BYTES:
            return None

        pending = _PendingRpc(event=threading.Event())
        with self._send_lock:
            with self._lock:
                ws = self._socket
                if not self._can_dispatch_rpc_locked() or ws is None:
                    return None
                self._pending[req_id] = pending
            try:
                ws.send(encoded)
            except Exception as err:
                with self._lock:
                    self._pending.pop(req_id, None)
                raise WsDisconnectedError("WebSocket send failed while dispatching RPC") from err

        wait_timeout = timeout_s if timeout_s > 0 else None
        if not pending.event.wait(timeout=wait_timeout):
            with self._lock:
                self._pending.pop(req_id, None)
            raise TimeoutError(f"WebSocket RPC timed out after {timeout_s}s ({path})")

        if pending.disconnected:
            raise WsDisconnectedError("WebSocket stream closed while request was in flight")
        return pending.status, pending.body

    def _send_json(self, ws: WebSocketLike, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, separators=(",", ":"))
        with self._send_lock:
            with self._lock:
                if self._socket is not ws:
                    return
            try:
                ws.send(encoded)
            except Exception as err:
                if self._on_error is not None:
                    self._on_error(err)

    def send_subscribe(self, customer_ids: Sequence[str], min_seq: int | None = None) -> None:
        with self._lock:
            ws = self._socket
        if not customer_ids or ws is None:
            return
        for chunk in self._cache.subscribe_chunks(customer_ids):
            payload: dict[str, Any] = {"type": "subscribe", "customer_ids": chunk}
            if min_seq is not None:
                payload["min_seq"] = min_seq
            self._send_json(ws, payload)

    def send_unsubscribe(self, customer_ids: Sequence[str]) -> None:
        with self._lock:
            ws = self._socket
        if not customer_ids or ws is None:
            return
        for chunk in self._cache.subscribe_chunks(customer_ids):
            self._send_json(ws, {"type": "unsubscribe", "customer_ids": chunk})

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            ws = self._socket
            self._socket = None
            pending_entries = self._drain_pending_locked()
        _notify_pending_disconnect(pending_entries)
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass
        self._cache.mark_disconnected()

    def _schedule_reconnect(self) -> None:
        with self._lock:
            if self._closed or self._reconnect_scheduled:
                return
            self._reconnect_scheduled = True
            exp = min(
                self._reconnect_max_ms,
                self._reconnect_base_ms * (2 ** min(self._reconnect_attempts, 16)),
            )
            self._reconnect_attempts += 1
            jitter = int(exp * 0.2 * self._jitter_fn())
            delay_s = min(self._reconnect_max_ms, exp + jitter) / 1000.0

        def wait_and_reconnect() -> None:
            cancelled = self._stop_event.wait(delay_s)
            with self._lock:
                self._reconnect_scheduled = False
            if not cancelled:
                self.ensure_connected()

        threading.Thread(target=wait_and_reconnect, daemon=True, name="attos-ws-backoff").start()
