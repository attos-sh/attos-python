from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Sequence
from typing import TypeVar

from ._generated import BalancesCheckReq, BalancesCheckResponse, StreamCustomerSnapshot, StreamServerFrame
from .quanta import parse_quanta

MAX_SUBSCRIBE_IDS_PER_FRAME = 256
DEFAULT_MAX_CACHED_CUSTOMERS = 1_000
SERVED_BY_CACHE = "cache"

_V = TypeVar("_V")


def _touch_lru(od: OrderedDict[str, _V], key: str, value: _V) -> None:
    if key in od:
        od[key] = value
        od.move_to_end(key)
    else:
        od[key] = value


class CustomerStreamCache:
    def __init__(
        self,
        *,
        max_customers: int = DEFAULT_MAX_CACHED_CUSTOMERS,
        max_min_seq_entries: int | None = None,
    ) -> None:
        self.max_customers = max(0, max_customers)
        default_min_seq = max(self.max_customers * 4, 1_024)
        self.max_min_seq_entries = max(
            1,
            max_min_seq_entries if max_min_seq_entries is not None else default_min_seq,
        )
        self._lock = threading.RLock()
        self._connected = False
        self._has_cursor = False
        self._recording_id: int | None = None
        self._last_event_seq = 0
        self._watched: OrderedDict[str, StreamCustomerSnapshot | None] = OrderedDict()
        self._min_seq: OrderedDict[str, int] = OrderedDict()

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    def watched_ids(self) -> list[str]:
        with self._lock:
            return list(self._watched.keys())

    def watch(self, customer_ids: Sequence[str]) -> tuple[list[str], list[str]]:
        with self._lock:
            if self.max_customers == 0:
                return [], []
            added: list[str] = []
            added_set: set[str] = set()
            evicted: list[str] = []
            for cid in customer_ids:
                if cid in self._watched:
                    self._watched.move_to_end(cid)
                else:
                    self._watched[cid] = None
                    added.append(cid)
                    added_set.add(cid)
            while len(self._watched) > self.max_customers:
                oldest, _ = self._watched.popitem(last=False)
                if oldest in added_set:
                    added_set.remove(oldest)
                else:
                    evicted.append(oldest)
            if len(added_set) < len(added):
                added = [cid for cid in added if cid in added_set]
            return added, evicted

    def unwatch(self, customer_ids: Sequence[str]) -> list[str]:
        with self._lock:
            removed: list[str] = []
            for cid in customer_ids:
                if cid in self._watched:
                    del self._watched[cid]
                    removed.append(cid)
            return removed

    def subscribe_chunks(self, ids: Sequence[str] | None = None) -> list[list[str]]:
        with self._lock:
            items = list(self._watched.keys()) if ids is None else list(ids)
        return [
            items[i : i + MAX_SUBSCRIBE_IDS_PER_FRAME]
            for i in range(0, len(items), MAX_SUBSCRIBE_IDS_PER_FRAME)
        ]

    def note_mutation_seq(self, customer_id: str, event_seq: int) -> None:
        if isinstance(event_seq, bool) or not isinstance(event_seq, int) or event_seq <= 0:
            return
        with self._lock:
            prev = self._min_seq.get(customer_id, 0)
            _touch_lru(self._min_seq, customer_id, max(prev, event_seq))
            while len(self._min_seq) > self.max_min_seq_entries:
                self._min_seq.popitem(last=False)

    def required_min_seq(self, customer_id: str, explicit_min_seq: int | None = None) -> int:
        with self._lock:
            tracked = self._min_seq.get(customer_id, 0)
        explicit = explicit_min_seq if explicit_min_seq is not None else 0
        return max(tracked, explicit)

    def get_cached_customer(
        self,
        customer_id: str,
        now_ms: int,
        explicit_min_seq: int | None = None,
    ) -> StreamCustomerSnapshot | None:
        with self._lock:
            if not self._connected:
                return None
            snap = self._watched.get(customer_id)
            if snap is None:
                return None
            valid_until = snap["valid_until_ms"]
            if valid_until is not None and now_ms >= valid_until:
                return None
            if snap["event_seq"] < self.required_min_seq(customer_id, explicit_min_seq):
                return None
            self._watched.move_to_end(customer_id)
            return snap

    def evaluate_local_check(
        self,
        req: BalancesCheckReq,
        *,
        idempotency_key: str | None = None,
        now_ms: int,
    ) -> BalancesCheckResponse | None:
        if req.get("send_event") is True:
            return None
        if req.get("consistency") == "strong":
            return None
        if idempotency_key is not None:
            return None
        overage = req.get("overage_behavior")
        if overage is not None and overage != "cap_or_reject":
            return None
        props = req.get("properties")
        if props is not None and len(props) > 0:
            return None
        entity_id = req.get("entity_id")
        if entity_id == "":
            return None

        required_q = parse_quanta(req["required"])
        if required_q is None or required_q < 0:
            return None

        snap = self.get_cached_customer(req["customer_id"], now_ms, req.get("min_seq"))
        if snap is None:
            return None

        feature_id = req["feature_id"]
        if entity_id is not None:
            matches = [
                b for b in snap["balances"] if b["feature_id"] == feature_id and b["entity_id"] == entity_id
            ]
        else:
            matches = [
                b for b in snap["balances"] if b["feature_id"] == feature_id and b["entity_idx"] == 0
            ]

        if len(matches) != 1:
            return None
        bal = matches[0]
        if not bal["local_check_eligible"]:
            return None
        remaining_q = parse_quanta(bal["remaining"])
        if remaining_q is None:
            return None

        return {
            "allowed": remaining_q >= required_q,
            "unlimited": False,
            "granted": bal["granted"],
            "usage": bal["usage"],
            "remaining": bal["remaining"],
            "credit_system_idx": 0,
            "replayed": False,
            "event_seq": snap["event_seq"],
            "served_by": SERVED_BY_CACHE,
        }

    def apply_server_frame(self, frame: StreamServerFrame) -> None:
        with self._lock:
            ftype = frame["type"]
            if ftype == "hello":
                recording_changed = self._has_cursor and frame["recording_id"] != self._recording_id
                seq_regressed = self._has_cursor and frame["event_seq"] < self._last_event_seq
                if recording_changed or seq_regressed:
                    self._clear_snapshots()
                    self._min_seq.clear()
                self._connected = True
                self._has_cursor = True
                self._recording_id = frame["recording_id"]
                self._last_event_seq = frame["event_seq"]
                return

            if ftype == "snapshot":
                cust = frame["customer"]
                if self._has_cursor and cust["recording_id"] != self._recording_id:
                    return
                if not self._has_cursor:
                    self._has_cursor = True
                    self._recording_id = cust["recording_id"]
                self._last_event_seq = max(self._last_event_seq, cust["event_seq"])
                cid = cust["id"]
                if cid not in self._watched:
                    return
                existing = self._watched.get(cid)
                if existing is not None and existing["event_seq"] > cust["event_seq"]:
                    return
                _touch_lru(self._watched, cid, cust)
                return

            if ftype == "invalidate":
                self._last_event_seq = max(self._last_event_seq, frame["event_seq"])
                cid = frame["customer_id"]
                if cid in self._watched:
                    self._watched[cid] = None
                return

            if ftype == "catalog_changed":
                self._last_event_seq = max(self._last_event_seq, frame["event_seq"])
                self._clear_snapshots()
                return

            if ftype == "resync_required":
                self._clear_snapshots()
                recording_changed = self._has_cursor and frame["recording_id"] != self._recording_id
                seq_regressed = self._has_cursor and frame["event_seq"] < self._last_event_seq
                reason = frame["reason"]
                if recording_changed or (reason == "replica_reset" and seq_regressed):
                    self._min_seq.clear()
                if reason == "replica_unavailable":
                    self._connected = False
                    self._has_cursor = False
                else:
                    if reason != "lagged":
                        self._connected = True
                    self._has_cursor = self._connected
                self._recording_id = frame["recording_id"]
                self._last_event_seq = frame["event_seq"]
                return

    def mark_disconnected(self) -> None:
        with self._lock:
            self._connected = False
            self._clear_snapshots()

    def reconnect_query(self) -> str:
        with self._lock:
            if not self._has_cursor:
                return ""
            if self._recording_id is not None:
                return f"recording_id={self._recording_id}&last_event_seq={self._last_event_seq}"
            return f"last_event_seq={self._last_event_seq}"

    def _clear_snapshots(self) -> None:
        for cid in list(self._watched.keys()):
            self._watched[cid] = None
