from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
import threading
from typing import Any

from .http import RequestOptions


def _remap(value: str, mapping: Mapping[str, str] | None) -> str:
    if mapping and value in mapping:
        return mapping[value]
    return value


def _build_headers(value_property: str | None) -> dict[str, str] | None:
    if value_property and value_property.strip():
        return {"x-attos-value-property": value_property.strip()}
    return None


class _BaseCompatClient:
    """Shared setup and bounded shadow mirroring for drop-in competitor ingest shims."""

    def __init__(
        self,
        attos: Any,
        *,
        value_property: str | None = None,
        customer_id_map: Mapping[str, str] | None = None,
        feature_id_map: Mapping[str, str] | None = None,
        primary: Callable[[Sequence[dict[str, Any]]], Any] | None = None,
        on_shadow_error: Callable[[Exception], None] | None = None,
        max_in_flight: int = 32,
    ) -> None:
        self._attos = attos
        self._value_property = value_property
        self._customer_id_map = customer_id_map
        self._feature_id_map = feature_id_map
        self._primary = primary
        self._on_shadow_error = on_shadow_error
        self._max_in_flight = max(1, max_in_flight)
        self._in_flight = 0
        self._lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = (
            ThreadPoolExecutor(max_workers=4, thread_name_prefix="attos-compat-shadow")
            if primary is not None
            else None
        )

    def _report_shadow_error(self, err: Exception) -> None:
        if self._on_shadow_error is None:
            return
        try:
            self._on_shadow_error(err)
        except Exception:
            pass

    def _send_or_mirror(
        self,
        path: str,
        body: Any,
        events: Sequence[dict[str, Any]],
    ) -> Any:
        opts = RequestOptions(headers=_build_headers(self._value_property))

        def mirror() -> Any:
            return self._attos.post_raw(path, body, opts)

        if self._primary is None:
            return mirror()

        with self._lock:
            if self._in_flight >= self._max_in_flight:
                self._report_shadow_error(RuntimeError("shadow compat queue full"))
                return self._primary(events)
            self._in_flight += 1

        def _run_mirror() -> None:
            try:
                mirror()
            except Exception as err:
                self._report_shadow_error(err)
            finally:
                with self._lock:
                    self._in_flight -= 1

        try:
            assert self._executor is not None
            self._executor.submit(_run_mirror)
        except Exception as err:
            with self._lock:
                self._in_flight -= 1
            self._report_shadow_error(err)
        return self._primary(events)


class MetronomeCompatClient(_BaseCompatClient):
    """Drop-in Metronome usage ingest shim targeting POST /compat/metronome/v1/ingest."""

    def ingest(self, events: Sequence[dict[str, Any]]) -> Any:
        mapped = []
        for ev in events:
            item = dict(ev)
            if item.get("customer_id"):
                item["customer_id"] = _remap(str(item["customer_id"]), self._customer_id_map)
            if item.get("event_type"):
                item["event_type"] = _remap(str(item["event_type"]), self._feature_id_map)
            mapped.append(item)
        return self._send_or_mirror("/compat/metronome/v1/ingest", mapped, events)


class OrbCompatClient(_BaseCompatClient):
    """Drop-in Orb event ingest shim targeting POST /compat/orb/v1/events."""

    def ingest_events(self, events: Sequence[dict[str, Any]]) -> Any:
        mapped_events = []
        for ev in events:
            item = dict(ev)
            for key in ("external_customer_id", "customer_id"):
                raw = item.get(key)
                if raw is None or (isinstance(raw, str) and not raw.strip()):
                    item.pop(key, None)
                else:
                    item[key] = _remap(str(raw), self._customer_id_map)
            if item.get("event_name"):
                item["event_name"] = _remap(str(item["event_name"]), self._feature_id_map)
            mapped_events.append(item)
        return self._send_or_mirror(
            "/compat/orb/v1/events",
            {"events": mapped_events},
            events,
        )
