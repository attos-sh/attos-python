from __future__ import annotations

import json
import threading
import uuid
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any, Literal, TypedDict, TypeVar

from ._generated import BalancesCheckReq, BalancesCheckResponse, BalancesTrackReq, BalancesTrackResponse
from .http import AttosApiError

ParityKind = Literal["check", "track"]


class ParityObservation(TypedDict, total=False):
    allowed: bool
    remaining: str
    usage: str
    status_code: int


class _ParityTraceRecordRequired(TypedDict):
    request_id: str
    kind: ParityKind
    request: Any
    primary: ParityObservation


class ParityTraceRecord(_ParityTraceRecordRequired, total=False):
    candidate: ParityObservation


ParityRecordSink = Callable[[str, ParityTraceRecord], None]
_ReqT = TypeVar("_ReqT")
_RespT = TypeVar("_RespT")


def format_parity_trace_line(record: ParityTraceRecord) -> str:
    return json.dumps(record, separators=(",", ":"))


def create_jsonl_file_sink(file_path: str) -> ParityRecordSink:
    """Create a thread-safe append-only JSONL file sink compatible with `attos parity`."""
    write_lock = threading.Lock()

    def sink(line: str, _record: ParityTraceRecord) -> None:
        with write_lock:
            with open(file_path, "a", encoding="utf-8") as fh:
                fh.write(f"{line}\n")

    return sink


def _error_to_status(err: BaseException) -> int:
    return err.status if isinstance(err, AttosApiError) else 500


def _extract_check_observation(res: BalancesCheckResponse) -> ParityObservation:
    return {
        "allowed": res["allowed"],
        "remaining": res["remaining"],
        "usage": res["usage"],
        "status_code": 200,
    }


def _extract_track_observation(res: BalancesTrackResponse) -> ParityObservation:
    return {
        "remaining": res["remaining_after"],
        "status_code": 200,
    }


class ShadowParityClient:
    """Non-blocking dual-write helper producing ParityTraceRecord JSONL for `attos parity`."""

    def __init__(
        self,
        *,
        sink: ParityRecordSink,
        max_in_flight: int = 256,
        on_error: Callable[[Exception], None] | None = None,
        on_drop: Callable[[ParityTraceRecord], None] | None = None,
        id_factory: Callable[[], str] | None = None,
    ) -> None:
        self._sink = sink
        self._max_in_flight = max(1, max_in_flight)
        self._on_error = on_error
        self._on_drop = on_drop
        self._id_factory = id_factory or (lambda: str(uuid.uuid4()))
        self._cand_executor = ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="attos-parity-cand"
        )
        self._sink_executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="attos-parity-sink"
        )
        self._cond = threading.Condition()
        self._in_flight = 0

    def shadow_check(
        self,
        req: BalancesCheckReq,
        primary_fn: Callable[[], BalancesCheckResponse],
        candidate_fn: Callable[[], BalancesCheckResponse],
    ) -> BalancesCheckResponse:
        return self._run_shadow("check", req, primary_fn, candidate_fn, _extract_check_observation)

    def shadow_track(
        self,
        req: BalancesTrackReq,
        primary_fn: Callable[[], BalancesTrackResponse],
        candidate_fn: Callable[[], BalancesTrackResponse],
    ) -> BalancesTrackResponse:
        return self._run_shadow("track", req, primary_fn, candidate_fn, _extract_track_observation)

    def _acquire_slot(self) -> bool:
        with self._cond:
            if self._in_flight >= self._max_in_flight:
                return False
            self._in_flight += 1
            return True

    def _release_slot(self) -> None:
        with self._cond:
            self._in_flight -= 1
            if self._in_flight == 0:
                self._cond.notify_all()

    def _emit_drop(
        self,
        request_id: str,
        kind: ParityKind,
        request: Any,
        primary: ParityObservation,
    ) -> None:
        if self._on_drop is not None:
            self._on_drop(
                {
                    "request_id": request_id,
                    "kind": kind,
                    "request": request,
                    "primary": primary,
                }
            )

    def _run_shadow(
        self,
        kind: ParityKind,
        req: _ReqT,
        primary_fn: Callable[[], _RespT],
        candidate_fn: Callable[[], _RespT],
        map_observation: Callable[[_RespT], ParityObservation],
    ) -> _RespT:
        request_id = self._id_factory()
        if not self._acquire_slot():
            try:
                primary_res = primary_fn()
            except Exception as err:
                self._emit_drop(request_id, kind, req, {"status_code": _error_to_status(err)})
                raise
            self._emit_drop(request_id, kind, req, map_observation(primary_res))
            return primary_res

        try:
            candidate_future = self._cand_executor.submit(candidate_fn)
        except Exception:
            self._release_slot()
            return primary_fn()

        try:
            primary_res = primary_fn()
        except Exception as err:
            self._attach_trace(
                request_id,
                kind,
                req,
                {"status_code": _error_to_status(err)},
                candidate_future,
                map_observation,
            )
            raise
        except BaseException:
            self._release_slot()
            raise

        self._attach_trace(
            request_id,
            kind,
            req,
            map_observation(primary_res),
            candidate_future,
            map_observation,
        )
        return primary_res

    def _attach_trace(
        self,
        request_id: str,
        kind: ParityKind,
        request: Any,
        primary: ParityObservation,
        candidate_future: Future[_RespT],
        map_candidate: Callable[[_RespT], ParityObservation],
    ) -> None:
        def on_cand_done(fut: Future[_RespT]) -> None:
            err = fut.exception()
            if err is not None:
                cand_obs: ParityObservation = {"status_code": _error_to_status(err)}
            else:
                cand_obs = map_candidate(fut.result())

            record: ParityTraceRecord = {
                "request_id": request_id,
                "kind": kind,
                "request": request,
                "primary": primary,
                "candidate": cand_obs,
            }

            def write_sink() -> None:
                try:
                    self._sink(format_parity_trace_line(record), record)
                except Exception as sink_err:
                    if self._on_error is not None:
                        self._on_error(sink_err)
                finally:
                    self._release_slot()

            try:
                self._sink_executor.submit(write_sink)
            except Exception as submit_err:
                self._release_slot()
                if self._on_error is not None:
                    self._on_error(submit_err)

        candidate_future.add_done_callback(on_cand_done)

    def flush(self) -> None:
        with self._cond:
            self._cond.wait_for(lambda: self._in_flight == 0)

    def close(self) -> None:
        self.flush()
        self._cand_executor.shutdown(wait=True)
        self._sink_executor.shutdown(wait=True)


MigrationPhase = Literal["shadow", "cutover"]


class MigrationShadowBridge:
    """Two-phase migration bridge wrapping ShadowParityClient.

    In "shadow" phase, legacy is authoritative and Attos runs in shadow.
    In "cutover" phase, Attos is authoritative and legacy is skipped unless
    shadow_legacy_on_cutover=True.
    """

    def __init__(
        self,
        *,
        sink: ParityRecordSink,
        phase: MigrationPhase = "shadow",
        shadow_legacy_on_cutover: bool = False,
        max_in_flight: int = 256,
        on_error: Callable[[Exception], None] | None = None,
        on_drop: Callable[[ParityTraceRecord], None] | None = None,
        id_factory: Callable[[], str] | None = None,
    ) -> None:
        if phase not in ("shadow", "cutover"):
            raise ValueError(f"invalid migration phase: {phase!r}")
        self._parity = ShadowParityClient(
            sink=sink,
            max_in_flight=max_in_flight,
            on_error=on_error,
            on_drop=on_drop,
            id_factory=id_factory,
        )
        self._lock = threading.Lock()
        self._phase: MigrationPhase = phase
        self._shadow_legacy_on_cutover = shadow_legacy_on_cutover

    @property
    def phase(self) -> MigrationPhase:
        with self._lock:
            return self._phase

    def set_phase(self, next_phase: MigrationPhase) -> None:
        if next_phase not in ("shadow", "cutover"):
            raise ValueError(f"invalid migration phase: {next_phase!r}")
        with self._lock:
            self._phase = next_phase

    def check(
        self,
        req: BalancesCheckReq,
        legacy_fn: Callable[[], BalancesCheckResponse],
        attos_fn: Callable[[], BalancesCheckResponse],
    ) -> BalancesCheckResponse:
        current = self.phase
        if current == "shadow":
            return self._parity.shadow_check(req, legacy_fn, attos_fn)
        if self._shadow_legacy_on_cutover:
            return self._parity.shadow_check(req, attos_fn, legacy_fn)
        return attos_fn()

    def track(
        self,
        req: BalancesTrackReq,
        legacy_fn: Callable[[], BalancesTrackResponse],
        attos_fn: Callable[[], BalancesTrackResponse],
    ) -> BalancesTrackResponse:
        current = self.phase
        if current == "shadow":
            return self._parity.shadow_track(req, legacy_fn, attos_fn)
        if self._shadow_legacy_on_cutover:
            return self._parity.shadow_track(req, attos_fn, legacy_fn)
        return attos_fn()

    def flush(self) -> None:
        self._parity.flush()

    def close(self) -> None:
        self._parity.close()


def create_migration_shadow_bridge(
    *,
    sink: ParityRecordSink,
    phase: MigrationPhase = "shadow",
    shadow_legacy_on_cutover: bool = False,
    max_in_flight: int = 256,
    on_error: Callable[[Exception], None] | None = None,
    on_drop: Callable[[ParityTraceRecord], None] | None = None,
    id_factory: Callable[[], str] | None = None,
) -> MigrationShadowBridge:
    return MigrationShadowBridge(
        sink=sink,
        phase=phase,
        shadow_legacy_on_cutover=shadow_legacy_on_cutover,
        max_in_flight=max_in_flight,
        on_error=on_error,
        on_drop=on_drop,
        id_factory=id_factory,
    )
