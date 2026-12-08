"""Dispatch order lifecycle service.

Implements the takeoff dispatch interface described in the task:

1. Issue a dispatch order (排单) with confirmed (locked) and pending
   (rerankable) seats plus a waitlist.  Issue is idempotent on the
   dispatch request id: retries recognize the original order and its
   current state and never create a second dispatch record.
2. Ingest late gust warnings.  A warning bulletin whose half-open
   ``[start, end)`` window covers the order launch time immediately
   withdraws the matching site from the *current* lineup; the original
   issued order stays fully queryable (immutable snapshot + event log).
3. Replenish vacancies from the waitlist while preserving every confirmed
   seat (fixed slot/site/status).  A constrained slot assignment reranks
   only pending/promoted seats and resolves wind-aspect collisions with
   confirmed seats, producing explicit decisions.
4. Same-warning corrections are arbitrated by monotonic revision inside a
   ``BEGIN IMMEDIATE`` transaction: stale/duplicate bulletins are
   suppressed and can never restore a withdrawn site.  Withdrawal is
   one-way for the order lifecycle.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import itertools
import json
import sqlite3
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from paraglider_ridge_rank.ridge_wal_db import RidgeWalStore
from paraglider_ridge_rank.shear_win_rerank.service import compute_thermal_decay, merge_half_open_intervals, parse_utc_epoch

from .contracts import (
    ACTIVE_SEAT_STATUSES,
    EVENT_ORDER_ISSUED,
    EVENT_REPLENISHED,
    EVENT_SEAT_CONFIRMED,
    EVENT_SEATS_RERANKED,
    EVENT_SITE_WITHDRAWN,
    EVENT_WARNING_DUPLICATE_SUPPRESSED,
    EVENT_WARNING_RECEIVED,
    EVENT_WARNING_STALE_SUPPRESSED,
    ORDER_ALERTED,
    ORDER_ISSUED,
    ORDER_REPLENISHED,
    REASON_ASPECT_COLLISION_CONFIRMED,
    REASON_ASPECT_SCATTER_REBALANCE,
    REASON_COLLISION_AVOIDANCE,
    REASON_DUPLICATE_WARNING_REVISION,
    REASON_GUST_COVERS_LAUNCH,
    REASON_OK,
    REASON_PROMOTED_ADJACENT,
    REASON_PROMOTED_SEPARATED,
    REASON_QUEUE_BEHIND_HIGHER_SCORE,
    REASON_STALE_WARNING_REVISION,
    REASON_WAITLIST_ENVELOPE,
    REASON_WAITLIST_THERMAL_EXPIRED,
    REASON_WAITLIST_WARNING_COVERS,
    REASON_WARNING_NOT_COVERING,
    SEAT_CONFIRMED,
    SEAT_PENDING,
    SEAT_PROMOTED,
    SEAT_WITHDRAWN,
    WAITLIST_PROMOTED,
    WAITLIST_SKIPPED,
    WAITLIST_WAITING,
    DispatchEvent,
    DispatchOrder,
    DispatchSeat,
    IssueReceipt,
    PromotionDecision,
    RerankMove,
    ReplenishReport,
    SkippedWaitlistDecision,
    WaitlistEntry,
    WarningIngestReport,
    WarningItemReport,
    normalize_seat_status,
)

try:  # leaf module, always available in the project runtime
    from paraglider_ridge_rank.pilot_ctx_prep.service import azimuth_to_cardinal
except Exception:  # pragma: no cover - defensive fallback
    def azimuth_to_cardinal(deg: float) -> str:  # type: ignore[misc]
        sectors = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")
        return sectors[int(((float(deg) % 360.0 + 22.5) % 360.0) // 45.0)]


class DispatchOrderError(ValueError):
    """Base class for dispatch order domain errors."""

    reason_code = "DISPATCH_ORDER_ERROR"


class DispatchValidationError(DispatchOrderError):
    reason_code = "DISPATCH_INVALID_REQUEST"


class DispatchNotFoundError(DispatchOrderError, LookupError):
    reason_code = "DISPATCH_ORDER_NOT_FOUND"


@dataclass(frozen=True)
class DispatchReplenishConfig:
    """Tunables for thermal-window backfill and aspect collision handling."""

    thermal_half_life_min: float = 90.0
    min_thermal_decay_factor: float = 0.2
    base_score_weight: float = 0.65
    thermal_score_weight: float = 0.35
    max_consecutive_aspect: int = 1
    collision_angle_deg: float = 22.5
    max_exhaustive_items: int = 8
    arrangement_node_cap: int = 20000


@dataclass(frozen=True)
class _NormalizedWarning:
    warning_id: str
    revision: int | None
    site_ids: tuple[str, ...]
    intervals: tuple[Any, ...]
    notes: tuple[str, ...]
    raw: dict[str, Any]
    issued_utc: str


@dataclass
class _ReplenishPlan:
    """Internal planning artifacts for one selected promotion set."""

    ranked_seats: tuple[DispatchSeat, ...]
    moves: tuple[RerankMove, ...]
    promo_decisions: tuple[PromotionDecision, ...]
    wl_updates: dict[str, WaitlistEntry]
    assignment: dict[str, int]
    adjacent_collision_wl_ids: tuple[str, ...]


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _first_str(raw: Mapping[str, Any], keys: Sequence[str], default: str = "") -> str:
    for key in keys:
        value = raw.get(key)
        if value is not None and str(value).strip() != "":
            return str(value).strip()
    return default


def _first_float(raw: Mapping[str, Any], keys: Sequence[str], default: float = 0.0) -> float:
    for key in keys:
        value = raw.get(key)
        if value is None or isinstance(value, bool):
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return default


def _first_optional_float(raw: Mapping[str, Any], keys: Sequence[str]) -> float | None:
    for key in keys:
        value = raw.get(key)
        if value is None or isinstance(value, bool):
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return None


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    text = str(value).strip()
    if text == "":
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def extract_dispatch_request_id(payload: Mapping[str, Any]) -> str:
    """Resolve the idempotency key of a dispatch issue/retry request."""
    rid = _first_str(
        payload,
        (
            "request_id",
            "dispatch_request_id",
            "idempotency_key",
            "client_request_id",
            "order_request_id",
            "dispatch_id",
            "idempotencyKey",
        ),
    )
    if rid:
        return rid
    pilot = payload.get("pilot")
    if isinstance(pilot, Mapping):
        return _first_str(pilot, ("request_id",), "")
    return ""


def angular_diff_deg(a: float, b: float) -> float:
    diff = abs((float(a) - float(b)) % 360.0)
    return diff if diff <= 180.0 else 360.0 - diff


def aspects_collide(
    aspect_a: str,
    wind_a: float | None,
    az_a: float,
    aspect_b: str,
    wind_b: float | None,
    az_b: float,
    angle_threshold_deg: float,
) -> bool:
    """Wind-direction collision: same aspect bucket or close wind/launch bearing."""
    if aspect_a and aspect_b and aspect_a == aspect_b:
        return True
    bearing_a = wind_a if wind_a is not None else az_a
    bearing_b = wind_b if wind_b is not None else az_b
    if bearing_a is None or bearing_b is None:
        return False
    return angular_diff_deg(bearing_a, bearing_b) <= float(angle_threshold_deg) + 1e-9


def _seat_from_dict(raw: Mapping[str, Any], slot: int) -> DispatchSeat:
    if not isinstance(raw, Mapping):
        raise DispatchValidationError(f"seat entry must be an object, got {type(raw).__name__}")
    site_id = _first_str(
        raw,
        ("site_id", "site", "siteId", "site_ref", "seat_site_id", "seat_id", "id"),
        default=f"SITE-{slot}",
    )
    seat_uid = _first_str(raw, ("seat_uid", "uid", "seat_ref_id", "seatUid"), default=f"SEAT-{site_id}")
    aspect = _first_str(raw, ("aspect_bucket", "aspect", "wind_aspect", "aspect_bucket_name"))
    az = _first_float(raw, ("launch_azimuth_deg", "launch_azimuth", "azimuth_deg", "orientation", "launch_bearing"), 0.0)
    if not aspect:
        try:
            aspect = azimuth_to_cardinal(az)
        except Exception:  # pragma: no cover
            aspect = ""
    confirmed_flag = raw.get("confirmed")
    confirmed_bool = confirmed_flag if isinstance(confirmed_flag, bool) else None
    status_raw = raw.get("status") or raw.get("state") or raw.get("confirmation") or raw.get("confirm_state")
    status = normalize_seat_status(status_raw, confirmed_flag=confirmed_bool)
    if confirmed_bool is True:
        status = SEAT_CONFIRMED
    wind_dir = _first_optional_float(raw, ("wind_dir_deg", "wind_direction_deg", "wind_dir", "wind_direction"))
    extra: dict[str, Any] = {}
    if isinstance(raw.get("extra"), Mapping):
        extra = dict(raw["extra"])
    if "raw" not in extra:
        extra["raw"] = dict(raw)
    return DispatchSeat(
        seat_uid=seat_uid,
        slot=int(_as_int(raw.get("slot") if raw.get("slot") is not None else raw.get("position")) or slot),
        site_id=site_id,
        site_name=_first_str(raw, ("site_name", "name"), site_id),
        ridge_zone=_first_str(raw, ("ridge_zone", "zone")),
        terrain_type=_first_str(raw, ("terrain_type", "terrain")),
        aspect_bucket=aspect,
        launch_azimuth_deg=round(az, 4),
        wind_dir_deg=wind_dir,
        wind_speed_ms=_first_float(raw, ("wind_speed_ms", "wind_speed")),
        turbulence_idx=_first_float(raw, ("turbulence_idx", "turbulence")),
        min_wing_rating=_first_str(raw, ("min_wing_rating", "min_rating"), "EN-A"),
        thermal_peak_utc=_first_str(raw, ("thermal_peak_utc", "thermal_peak", "peak_utc")),
        thermal_lift_ms=_first_float(raw, ("thermal_lift_ms", "thermal_lift", "lift_ms")),
        score=_first_float(
            raw,
            ("score", "final_score", "replenish_score", "diversity_adjusted_score", "base_score", "raw_logit", "final_rank_score"),
        ),
        status=status,
        origin=_first_str(raw, ("origin", "seat_origin"), "initial") or "initial",
        confirmed=(status == SEAT_CONFIRMED),
        rank=int(_as_int(raw.get("rank")) or 0),
        reranked=bool(raw.get("reranked", False)),
        previous_slot=_as_int(raw.get("previous_slot")),
        collision_notes=tuple(str(x) for x in (raw.get("collision_notes") or ())),
        reason_codes=tuple(str(x) for x in (raw.get("reason_codes") or ())),
        withdrawn_warning_id=_first_str(raw, ("withdrawn_warning_id",)),
        withdrawn_revision=_as_int(raw.get("withdrawn_revision")),
        withdrawn_utc=_first_str(raw, ("withdrawn_utc",)),
        extra=extra,
    )


def _waitlist_from_dict(raw: Any, index: int) -> WaitlistEntry:
    if isinstance(raw, str):
        raw = {"site_id": raw}
    if not isinstance(raw, Mapping):
        raise DispatchValidationError(f"waitlist entry must be an object, got {type(raw).__name__}")
    site_id = _first_str(raw, ("site_id", "site", "siteId", "seat_id", "id"), default=f"WL-SITE-{index + 1}")
    waitlist_id = _first_str(raw, ("waitlist_id", "wl_id", "waitlist_ref", "id"), default=f"WL-{site_id}")
    aspect = _first_str(raw, ("aspect_bucket", "aspect", "wind_aspect"))
    az = _first_float(raw, ("launch_azimuth_deg", "launch_azimuth", "azimuth_deg", "orientation"), 0.0)
    if not aspect:
        try:
            aspect = azimuth_to_cardinal(az)
        except Exception:  # pragma: no cover
            aspect = ""
    warnings_raw = raw.get("shear_warnings") or raw.get("warnings") or raw.get("intervals") or ()
    shear_warnings = tuple(dict(w) for w in warnings_raw if isinstance(w, Mapping)) if isinstance(warnings_raw, Sequence) else ()
    extra: dict[str, Any] = {"raw": dict(raw)}
    if isinstance(raw.get("extra"), Mapping):
        extra.update(dict(raw["extra"]))
    return WaitlistEntry(
        waitlist_id=waitlist_id,
        site_id=site_id,
        site_name=_first_str(raw, ("site_name", "name"), site_id),
        ridge_zone=_first_str(raw, ("ridge_zone", "zone")),
        terrain_type=_first_str(raw, ("terrain_type", "terrain")),
        aspect_bucket=aspect,
        launch_azimuth_deg=round(az, 4),
        wind_dir_deg=_first_optional_float(raw, ("wind_dir_deg", "wind_direction_deg", "wind_dir")),
        wind_speed_ms=_first_float(raw, ("wind_speed_ms", "wind_speed")),
        turbulence_idx=_first_float(raw, ("turbulence_idx", "turbulence")),
        min_wing_rating=_first_str(raw, ("min_wing_rating", "min_rating"), "EN-A"),
        thermal_peak_utc=_first_str(raw, ("thermal_peak_utc", "thermal_peak", "peak_utc")),
        thermal_lift_ms=_first_float(raw, ("thermal_lift_ms", "thermal_lift", "lift_ms")),
        score=_first_float(
            raw,
            ("score", "final_score", "diversity_adjusted_score", "base_score", "raw_logit", "rank_score"),
        ),
        status=_first_str(raw, ("status",), WAITLIST_WAITING) or WAITLIST_WAITING,
        waitlist_rank=int(_as_int(raw.get("waitlist_rank") or raw.get("rank") or raw.get("order")) or index + 1),
        thermal_decay_factor=_first_float(raw, ("thermal_decay_factor", "decay")),
        replenish_score=_first_float(raw, ("replenish_score",)),
        promoted_seat_uid=_first_str(raw, ("promoted_seat_uid",)),
        collision_with_confirmed=tuple(str(x) for x in (raw.get("collision_with_confirmed") or ())),
        skip_reason=_first_str(raw, ("skip_reason",)),
        detail=_first_str(raw, ("detail", "note")),
        shear_warnings=shear_warnings,
        extra=extra,
    )


def _normalize_warning(raw: Any, ingest_index: int) -> _NormalizedWarning:
    if isinstance(raw, str):
        raw = {"warning_id": raw}
    if not isinstance(raw, Mapping):
        raise DispatchValidationError(f"warning bulletin must be an object, got {type(raw).__name__}")
    site_ids_raw = raw.get("site_ids") or raw.get("site_id_list")
    site_ids: list[str] = []
    if isinstance(site_ids_raw, Sequence) and not isinstance(site_ids_raw, (str, bytes)):
        site_ids = [str(x).strip() for x in site_ids_raw if str(x).strip()]
    single_site = _first_str(raw, ("site_id", "site", "siteId"))
    if single_site and single_site not in site_ids:
        site_ids.append(single_site)

    warning_id = _first_str(
        raw,
        ("warning_id", "alert_id", "warning_ref", "id", "gust_id"),
        default=f"GUST-{site_ids[0] if site_ids else 'ALL'}-{ingest_index}",
    )
    revision = _as_int(
        raw.get("revision")
        if raw.get("revision") is not None
        else raw.get("version")
        if raw.get("version") is not None
        else raw.get("rev")
        if raw.get("rev") is not None
        else raw.get("sequence")
        if raw.get("sequence") is not None
        else raw.get("seq")
    )
    intervals_raw: list[Mapping[str, Any]] = []
    for key in ("intervals", "windows", "warning_intervals", "time_windows"):
        value = raw.get(key)
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
            intervals_raw.extend(dict(item) for item in value if isinstance(item, Mapping))
    if raw.get("start_utc") or raw.get("start") or raw.get("start_time_utc"):
        intervals_raw.append(dict(raw))
    merged, _total_sec, notes = merge_half_open_intervals(intervals_raw)
    issued_utc = _first_str(raw, ("issued_utc", "created_utc", "event_time_utc", "received_utc", "issued_at"))
    return _NormalizedWarning(
        warning_id=warning_id,
        revision=revision,
        site_ids=tuple(site_ids),
        intervals=merged,
        notes=tuple(notes),
        raw=dict(raw),
        issued_utc=issued_utc,
    )


class DispatchOrderService:
    """SQLite-backed dispatch order aggregate with idempotent issuance."""

    def __init__(
        self,
        store: RidgeWalStore | None = None,
        config: DispatchReplenishConfig | None = None,
        envelope_checker: Callable[[dict[str, Any], dict[str, Any]], tuple[bool, tuple[str, ...]]] | None = None,
    ) -> None:
        self.store = store or RidgeWalStore(":memory:")
        self.config = config or DispatchReplenishConfig()
        # Optional safety envelope predicate injected by the pipeline
        # (pilot context dict, site dict) -> (eligible, reason_codes).
        self.site_envelope_checker = envelope_checker

    def update_config(self, config: DispatchReplenishConfig) -> None:
        self.config = config

    # ------------------------------------------------------------------
    # Serialization / loading
    # ------------------------------------------------------------------

    @staticmethod
    def _order_from_payload(data: Mapping[str, Any]) -> DispatchOrder:
        seats = tuple(_seat_from_dict(dict(s), int(s.get("slot", i + 1))) for i, s in enumerate(data.get("seats", ())))
        original = tuple(
            _seat_from_dict(dict(s), int(s.get("slot", i + 1)))
            for i, s in enumerate(data.get("original_seats", ()))
        )
        withdrawn = tuple(
            _seat_from_dict(dict(s), int(s.get("slot", i + 1)))
            for i, s in enumerate(data.get("withdrawn_seats", ()))
        )
        waitlist = tuple(_waitlist_from_dict(dict(w), i) for i, w in enumerate(data.get("waitlist", ())))
        bulletins = dict(data.get("bulletins", {}) or {})
        return DispatchOrder(
            order_id=str(data["order_id"]),
            request_id=str(data["request_id"]),
            launch_time_utc=str(data["launch_time_utc"]),
            launch_epoch=float(data.get("launch_epoch", 0.0)),
            target_seats=int(data.get("target_seats", len(original) or len(seats))),
            status=str(data.get("status", ORDER_ISSUED)),
            actor=str(data.get("actor", "dispatcher")),
            config_hash=str(data.get("config_hash", "")),
            pilot=dict(data.get("pilot", {}) or {}),
            seats=seats,
            original_seats=original,
            withdrawn_seats=withdrawn,
            waitlist=waitlist,
            bulletins=bulletins,
            created_utc=str(data.get("created_utc", "")),
            updated_utc=str(data.get("updated_utc", "")),
            version=int(data.get("version", 1)),
        )

    def _order_from_row(self, row: Mapping[str, Any]) -> DispatchOrder:
        return self._order_from_payload(row["payload"])

    def list_events(self, order_id: str) -> list[DispatchEvent]:
        rows = self.store.list_dispatch_events(order_id)
        return [
            DispatchEvent(
                seq_id=int(r["seq_id"]),
                order_id=str(r["order_id"]),
                event_type=str(r["event_type"]),
                created_utc=str(r["created_utc"]),
                actor=str(r["actor"]),
                payload=dict(r["payload"]),
            )
            for r in rows
        ]

    def serialize(self, order: DispatchOrder, *, with_events: bool = True) -> dict[str, Any]:
        events = self.list_events(order.order_id) if with_events else None
        return order.to_dict(events=events)

    def find_by_request_id(self, request_id: str) -> DispatchOrder | None:
        if not request_id:
            return None
        row = self.store.get_dispatch_order_by_request(request_id)
        return self._order_from_row(row) if row else None

    def get_order(self, order_id: str | None = None, request_id: str | None = None) -> DispatchOrder:
        row = None
        if request_id:
            row = self.store.get_dispatch_order_by_request(str(request_id))
        if row is None and order_id:
            row = self.store.get_dispatch_order(str(order_id))
        if row is None:
            raise DispatchNotFoundError(
                f"dispatch order not found: order_id={order_id!r} request_id={request_id!r}"
            )
        return self._order_from_row(row)

    def list_orders(self) -> list[DispatchOrder]:
        return [self._order_from_row(row) for row in self.store.list_dispatch_orders()]

    # ------------------------------------------------------------------
    # Issue (idempotent)
    # ------------------------------------------------------------------

    def _build_order(self, payload: Mapping[str, Any], request_id: str) -> DispatchOrder:
        order_id = _first_str(
            payload,
            ("order_id", "dispatch_order_id", "dispatchOrderId"),
            default=f"DO-{hashlib.sha256(request_id.encode('utf-8')).hexdigest()[:12].upper()}",
        )
        launch_raw = _first_str(
            payload,
            ("launch_time_utc", "launch_time", "takeoff_time_utc", "takeoff_time", "launch_utc"),
        )
        pilot = payload.get("pilot")
        pilot_dict = dict(pilot) if isinstance(pilot, Mapping) else {}
        if not launch_raw:
            launch_raw = _first_str(pilot_dict, ("launch_time_utc", "launch_time"), "")
        if not launch_raw:
            raise DispatchValidationError("missing required field: launch_time_utc")
        launch_epoch, canon_launch = parse_utc_epoch(launch_raw)

        seats_raw = payload.get("seats")
        if seats_raw is None:
            seats_raw = payload.get("slots") or payload.get("order_seats") or payload.get("dispatch_seats") or payload.get("lineup")
        if seats_raw is None:
            sites_raw = payload.get("sites")
            seats_raw = sites_raw if isinstance(sites_raw, list) else []
        if not isinstance(seats_raw, list) or not seats_raw:
            raise DispatchValidationError("dispatch order requires at least one seat/site")

        seats = [_seat_from_dict(item, slot=i + 1) for i, item in enumerate(seats_raw)]

        confirmed_site_ids = {
            str(x) for x in (payload.get("confirmed_site_ids") or payload.get("confirmed_sites") or ()) if str(x)
        }
        confirmed_seat_refs = {
            str(x)
            for x in (payload.get("confirmed_seat_ids") or payload.get("confirmed_uids") or payload.get("locked_seat_ids") or ())
            if str(x)
        }
        confirmed_count = _as_int(payload.get("confirmed_count") if payload.get("confirmed_count") is not None else payload.get("confirm_count"))
        explicit_status = any(
            isinstance(item, Mapping) and (item.get("status") or item.get("state") or item.get("confirmation") or isinstance(item.get("confirmed"), bool))
            for item in seats_raw
        )
        for idx, seat in enumerate(seats):
            is_confirmed = seat.status == SEAT_CONFIRMED
            if seat.site_id in confirmed_site_ids or seat.seat_uid in confirmed_seat_refs or seat.site_id in confirmed_seat_refs:
                seat = replace(seat, status=SEAT_CONFIRMED, confirmed=True)
                seats[idx] = seat
                is_confirmed = True
            if (
                not explicit_status
                and confirmed_count is not None
                and idx < max(0, confirmed_count)
                and seat.status != SEAT_CONFIRMED
            ):
                seats[idx] = replace(seat, status=SEAT_CONFIRMED, confirmed=True)

        # Guarantee unique seat uids while keeping site identity stable.
        seen_uids: dict[str, int] = {}
        for idx, seat in enumerate(seats):
            uid = seat.seat_uid
            if uid in seen_uids:
                seen_uids[uid] += 1
                seats[idx] = replace(seat, seat_uid=f"{uid}-S{seat.slot}")
            else:
                seen_uids[uid] = 1

        waitlist_raw = payload.get("waitlist")
        if waitlist_raw is None:
            waitlist_raw = payload.get("waitlist_entries") or payload.get("standby") or payload.get("候补") or []
        if isinstance(waitlist_raw, str):
            waitlist_raw = [waitlist_raw]
        waitlist = tuple(_waitlist_from_dict(item, i) for i, item in enumerate(waitlist_raw or ()))

        target_raw = payload.get("target_seats")
        if target_raw is None:
            target_raw = payload.get("target_slots") or payload.get("seat_count") or payload.get("capacity") or payload.get("top_k")
        target_seats = _as_int(target_raw) or len(seats)
        if target_seats < len(seats):
            target_seats = len(seats)

        return DispatchOrder(
            order_id=order_id,
            request_id=request_id,
            launch_time_utc=canon_launch,
            launch_epoch=launch_epoch,
            target_seats=int(target_seats),
            status=ORDER_ISSUED,
            actor=_first_str(payload, ("actor", "operator"), "dispatcher"),
            config_hash=_first_str(payload, ("config_hash",), "dispatch-bootstrap"),
            pilot=pilot_dict,
            seats=tuple(seats),
            original_seats=tuple(seats),  # immutable issued snapshot
            withdrawn_seats=(),
            waitlist=waitlist,
            bulletins={},
            created_utc="",
            updated_utc="",
            version=1,
        )

    @staticmethod
    def _append_event_conn(
        conn: sqlite3.Connection,
        order_id: str,
        event_type: str,
        payload: dict[str, Any],
        now_utc: str,
        actor: str,
    ) -> int:
        payload_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        cursor = conn.execute(
            """
            INSERT INTO dispatch_events (order_id, event_type, created_utc, actor, payload_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            (order_id, event_type, now_utc, actor, payload_json),
        )
        return int(cursor.lastrowid)

    def _write_order_conn(self, conn: sqlite3.Connection, order: DispatchOrder) -> None:
        payload_json = json.dumps(
            {
                "order_id": order.order_id,
                "request_id": order.request_id,
                "launch_time_utc": order.launch_time_utc,
                "launch_epoch": order.launch_epoch,
                "target_seats": order.target_seats,
                "status": order.status,
                "actor": order.actor,
                "config_hash": order.config_hash,
                "pilot": order.pilot,
                "seats": [s.to_dict() | {"extra": s.extra} for s in order.seats],
                "original_seats": [s.to_dict() | {"extra": s.extra} for s in order.original_seats],
                "withdrawn_seats": [s.to_dict() | {"extra": s.extra} for s in order.withdrawn_seats],
                "waitlist": [w.to_dict() | {"extra": w.extra} for w in order.waitlist],
                "bulletins": order.bulletins,
                "created_utc": order.created_utc,
                "updated_utc": order.updated_utc,
                "version": order.version,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        conn.execute(
            """
            UPDATE dispatch_orders
               SET status = ?, config_hash = ?, payload_json = ?, version = ?, updated_utc = ?
             WHERE order_id = ?
            """,
            (order.status, order.config_hash, payload_json, order.version, order.updated_utc, order.order_id),
        )

    def issue_order(self, payload: Mapping[str, Any]) -> IssueReceipt:
        """Issue a dispatch order; retries with the same request id replay current state."""
        if not isinstance(payload, Mapping):
            raise DispatchValidationError("request body must be a JSON object")
        request_id = extract_dispatch_request_id(payload)
        if not request_id:
            request_id = f"REQ-AUTO-{hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:12]}"

        with self.store.begin_immediate() as conn:
            existing = conn.execute(
                "SELECT * FROM dispatch_orders WHERE request_id = ? LIMIT 1",
                (request_id,),
            ).fetchone()
            if existing is not None:
                order = self._order_from_payload(json.loads(str(existing["payload_json"])))
                return IssueReceipt(order=order, replayed=True, created=False)

            order = self._build_order(payload, request_id)
            now_utc = _utc_now()
            order = replace(order, created_utc=now_utc, updated_utc=now_utc)
            payload_json = json.dumps(
                {
                    "order_id": order.order_id,
                    "request_id": order.request_id,
                    "launch_time_utc": order.launch_time_utc,
                    "launch_epoch": order.launch_epoch,
                    "target_seats": order.target_seats,
                    "status": order.status,
                    "actor": order.actor,
                    "config_hash": order.config_hash,
                    "pilot": order.pilot,
                    "seats": [s.to_dict() | {"extra": s.extra} for s in order.seats],
                    "original_seats": [s.to_dict() | {"extra": s.extra} for s in order.original_seats],
                    "withdrawn_seats": [],
                    "waitlist": [w.to_dict() | {"extra": w.extra} for w in order.waitlist],
                    "bulletins": {},
                    "created_utc": order.created_utc,
                    "updated_utc": order.updated_utc,
                    "version": order.version,
                },
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
            try:
                conn.execute(
                    """
                    INSERT INTO dispatch_orders (
                        order_id, request_id, status, config_hash, payload_json, version, created_utc, updated_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order.order_id,
                        order.request_id,
                        order.status,
                        order.config_hash,
                        payload_json,
                        order.version,
                        order.created_utc,
                        order.updated_utc,
                    ),
                )
            except sqlite3.IntegrityError:
                # Concurrent duplicate issue: recognize the winner's order/current state.
                row = conn.execute(
                    "SELECT * FROM dispatch_orders WHERE request_id = ? LIMIT 1", (request_id,)
                ).fetchone()
                if row is None:
                    raise
                order = self._order_from_payload(json.loads(str(row["payload_json"])))
                return IssueReceipt(order=order, replayed=True, created=False)

            self._append_event_conn(
                conn,
                order.order_id,
                EVENT_ORDER_ISSUED,
                {
                    "request_id": order.request_id,
                    "launch_time_utc": order.launch_time_utc,
                    "target_seats": order.target_seats,
                    "seat_ids": [s.site_id for s in order.seats],
                    "confirmed_ids": [s.site_id for s in order.seats if s.status == SEAT_CONFIRMED],
                    "pending_ids": [s.site_id for s in order.seats if s.status == SEAT_PENDING],
                    "waitlist_ids": [w.site_id for w in order.waitlist],
                },
                now_utc,
                order.actor,
            )
        return IssueReceipt(order=order, replayed=False, created=True)

    # ------------------------------------------------------------------
    # Warning ingestion with monotonic revision arbitration
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_target_order_ids(
        conn: sqlite3.Connection,
        bulletin: _NormalizedWarning,
        payload: Mapping[str, Any],
    ) -> list[str]:
        explicit_order = _first_str(bulletin.raw, ("order_id", "dispatch_order_id"), "") or _first_str(payload, ("order_id", "dispatch_order_id"), "")
        explicit_request = _first_str(bulletin.raw, ("request_id", "dispatch_request_id"), "") or _first_str(payload, ("request_id", "dispatch_request_id", "idempotency_key"), "")
        if explicit_order:
            row = conn.execute("SELECT order_id FROM dispatch_orders WHERE order_id = ? LIMIT 1", (explicit_order,)).fetchone()
            if row is None:
                raise DispatchNotFoundError(f"dispatch order not found: order_id={explicit_order!r}")
            return [str(row["order_id"])]
        if explicit_request:
            row = conn.execute("SELECT order_id FROM dispatch_orders WHERE request_id = ? LIMIT 1", (explicit_request,)).fetchone()
            if row is None:
                raise DispatchNotFoundError(f"dispatch order not found: request_id={explicit_request!r}")
            return [str(row["order_id"])]
        rows = conn.execute("SELECT order_id, payload_json FROM dispatch_orders").fetchall()
        matches: list[str] = []
        for row in rows:
            data = json.loads(str(row["payload_json"]))
            order = DispatchOrderService._order_from_payload(data)
            if bulletin.site_ids:
                active_sites = {s.site_id for s in order.active_seats()}
                withdrawn_sites = set(order.withdrawn_ids())
                if any(sid in active_sites or sid in withdrawn_sites for sid in bulletin.site_ids):
                    matches.append(str(row["order_id"]))
            else:
                matches.append(str(row["order_id"]))
        return matches

    def _apply_warning_conn(
        self,
        conn: sqlite3.Connection,
        order: DispatchOrder,
        bulletin: _NormalizedWarning,
        now_utc: str,
        actor: str,
    ) -> tuple[WarningItemReport, DispatchOrder]:
        cursor_row = conn.execute(
            "SELECT max_revision FROM dispatch_warning_cursors WHERE order_id = ? AND warning_id = ? LIMIT 1",
            (order.order_id, bulletin.warning_id),
        ).fetchone()
        known_revision = int(cursor_row["max_revision"]) if cursor_row is not None else None

        stale = (
            bulletin.revision is not None
            and known_revision is not None
            and bulletin.revision <= known_revision
        )
        if stale:
            duplicate = bulletin.revision == known_revision
            event_type = EVENT_WARNING_DUPLICATE_SUPPRESSED if duplicate else EVENT_WARNING_STALE_SUPPRESSED
            reason = REASON_DUPLICATE_WARNING_REVISION if duplicate else REASON_STALE_WARNING_REVISION
            self._append_event_conn(
                conn,
                order.order_id,
                event_type,
                {
                    "warning_id": bulletin.warning_id,
                    "incoming_revision": bulletin.revision,
                    "known_revision": known_revision,
                    "site_ids": list(bulletin.site_ids),
                    "note": "old bulletin suppressed; withdrawn sites stay withdrawn",
                },
                now_utc,
                actor,
            )
            report = WarningItemReport(
                warning_id=bulletin.warning_id,
                revision=bulletin.revision,
                order_id=order.order_id,
                applied=False,
                reason_code=reason,
                covers_launch=False,
                target_site_ids=bulletin.site_ids,
                detail=f"incoming revision {bulletin.revision} <= applied revision {known_revision}",
            )
            return report, order

        covers = any(iv.contains(order.launch_epoch) for iv in bulletin.intervals)
        target_set = set(bulletin.site_ids)
        if target_set:
            matched_active = [s for s in order.seats if s.is_active() and s.site_id in target_set]
            already_withdrawn = [s.site_id for s in order.withdrawn_seats if s.site_id in target_set]
        else:
            matched_active = list(order.active_seats())
            already_withdrawn = list(order.withdrawn_ids())

        withdrawn_ids: list[str] = []
        new_withdrawn: list[DispatchSeat] = list(order.withdrawn_seats)
        new_seats: list[DispatchSeat] = []
        for seat in order.seats:
            if seat.is_active() and (not target_set or seat.site_id in target_set) and covers:
                wseat = replace(
                    seat,
                    status=SEAT_WITHDRAWN,
                    confirmed=False if seat.status == SEAT_CONFIRMED else seat.confirmed,
                    reranked=False,
                    collision_notes=seat.collision_notes + (REASON_GUST_COVERS_LAUNCH,),
                    reason_codes=tuple(dict.fromkeys(seat.reason_codes + (REASON_GUST_COVERS_LAUNCH, "SHEAR_WINDOW_EXCLUDED"))),
                    withdrawn_warning_id=bulletin.warning_id,
                    withdrawn_revision=bulletin.revision,
                    withdrawn_utc=now_utc,
                )
                new_withdrawn.append(wseat)
                withdrawn_ids.append(seat.site_id)
                self._append_event_conn(
                    conn,
                    order.order_id,
                    EVENT_SITE_WITHDRAWN,
                    {
                        "site_id": seat.site_id,
                        "seat_uid": seat.seat_uid,
                        "slot": seat.slot,
                        "warning_id": bulletin.warning_id,
                        "revision": bulletin.revision,
                        "launch_time_utc": order.launch_time_utc,
                        "interval": [
                            {"start_utc": iv.start_utc, "end_utc": iv.end_utc, "severity": iv.severity}
                            for iv in bulletin.intervals
                        ],
                        "reason_code": REASON_GUST_COVERS_LAUNCH,
                        "policy": "site removed from current lineup; original order retained",
                    },
                    now_utc,
                    actor,
                )
            else:
                new_seats.append(seat)

        if not covers or (covers and not withdrawn_ids and bool(already_withdrawn)):
            self._append_event_conn(
                conn,
                order.order_id,
                EVENT_WARNING_RECEIVED,
                {
                    "warning_id": bulletin.warning_id,
                    "revision": bulletin.revision,
                    "site_ids": list(bulletin.site_ids),
                    "covers_launch": covers,
                    "launch_time_utc": order.launch_time_utc,
                    "interval": [
                        {"start_utc": iv.start_utc, "end_utc": iv.end_utc, "severity": iv.severity}
                        for iv in bulletin.intervals
                    ],
                    "reason_code": REASON_WARNING_NOT_COVERING if not covers else REASON_GUST_COVERS_LAUNCH,
                    "already_withdrawn_site_ids": list(already_withdrawn),
                    "policy": (
                        "newest correction does not cover launch; prior withdrawals remain sticky"
                        if not covers
                        else "correction covers launch but site was already withdrawn; withdrawal is one-way"
                    ),
                },
                now_utc,
                actor,
            )

        bulletins = dict(order.bulletins)
        bulletins[bulletin.warning_id] = {
            "revision": bulletin.revision,
            "site_ids": list(bulletin.site_ids),
            "intervals": [
                {"start_utc": iv.start_utc, "end_utc": iv.end_utc, "start_epoch": iv.start_epoch, "end_epoch": iv.end_epoch}
                for iv in bulletin.intervals
            ],
            "notes": list(bulletin.notes),
            "received_utc": now_utc,
            "raw": bulletin.raw,
        }
        new_status = ORDER_ALERTED if withdrawn_ids else order.status
        updated = replace(
            order,
            seats=tuple(new_seats),
            withdrawn_seats=tuple(new_withdrawn),
            bulletins=bulletins,
            status=new_status,
            version=order.version + 1,
            updated_utc=now_utc,
        )
        self._write_order_conn(conn, updated)

        cursor_revision = bulletin.revision if bulletin.revision is not None else (known_revision or 0)
        cursor_payload = json.dumps(bulletin.raw, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        conn.execute(
            """
            INSERT INTO dispatch_warning_cursors (order_id, warning_id, max_revision, latest_payload_json, updated_utc)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(order_id, warning_id) DO UPDATE SET
                max_revision = excluded.max_revision,
                latest_payload_json = excluded.latest_payload_json,
                updated_utc = excluded.updated_utc
            """,
            (order.order_id, bulletin.warning_id, cursor_revision, cursor_payload, now_utc),
        )

        if withdrawn_ids:
            report_reason = REASON_GUST_COVERS_LAUNCH
            report_detail = f"withdrew {len(withdrawn_ids)} site(s)"
        elif covers:
            report_reason = REASON_GUST_COVERS_LAUNCH
            report_detail = (
                "warning covers launch but target site(s) already withdrawn: "
                + ",".join(already_withdrawn)
            )
        else:
            report_reason = REASON_WARNING_NOT_COVERING
            report_detail = "warning does not cover launch time; no seat changed"

        report = WarningItemReport(
            warning_id=bulletin.warning_id,
            revision=bulletin.revision,
            order_id=order.order_id,
            applied=True,
            reason_code=report_reason,
            covers_launch=covers,
            target_site_ids=bulletin.site_ids,
            withdrawn_site_ids=tuple(withdrawn_ids),
            already_withdrawn_site_ids=tuple(already_withdrawn),
            detail=report_detail,
        )
        return report, updated

    def ingest_warnings(self, payload: Mapping[str, Any] | Sequence[Mapping[str, Any]]) -> WarningIngestReport:
        """Ingest one bulletin or a batch; arbitrate revisions under one write tx."""
        if isinstance(payload, Mapping) and ("warnings" in payload or "bulletins" in payload or "alerts" in payload):
            raw_bulletins = payload.get("warnings") or payload.get("bulletins") or payload.get("alerts") or []
            batch_target = payload
        elif isinstance(payload, Sequence) and not isinstance(payload, (str, bytes)):
            raw_bulletins = payload
            batch_target = {}
        elif isinstance(payload, Mapping):
            raw_bulletins = [payload]
            batch_target = payload
        else:
            raise DispatchValidationError("warning ingest requires a bulletin object or a warnings list")

        bulletins = [_normalize_warning(item, i) for i, item in enumerate(raw_bulletins)]
        now_utc = _utc_now()
        actor = str(batch_target.get("actor", "warning-ingest") if isinstance(batch_target, Mapping) else "warning-ingest")

        reports: list[WarningItemReport] = []
        affected_orders: dict[str, DispatchOrder] = {}
        with self.store.begin_immediate() as conn:
            for bulletin in bulletins:
                target_ids = self._resolve_target_order_ids(conn, bulletin, batch_target if isinstance(batch_target, Mapping) else {})
                if not target_ids:
                    reports.append(
                        WarningItemReport(
                            warning_id=bulletin.warning_id,
                            revision=bulletin.revision,
                            order_id="",
                            applied=False,
                            reason_code=REASON_NO_MATCHING_ORDER,
                            covers_launch=any(iv.contains(0.0) for iv in bulletin.intervals),
                            target_site_ids=bulletin.site_ids,
                            detail="no dispatch order matches the warning target",
                        )
                    )
                    continue
                for order_id in target_ids:
                    row = conn.execute(
                        "SELECT payload_json FROM dispatch_orders WHERE order_id = ? LIMIT 1", (order_id,)
                    ).fetchone()
                    order = self._order_from_payload(json.loads(str(row["payload_json"])))
                    report, updated = self._apply_warning_conn(conn, order, bulletin, now_utc, actor)
                    reports.append(report)
                    affected_orders[order_id] = updated
            order_objs = tuple(affected_orders.values())
        applied = sum(1 for r in reports if r.applied)
        suppressed = sum(
            1 for r in reports if r.reason_code in (REASON_STALE_WARNING_REVISION, REASON_DUPLICATE_WARNING_REVISION)
        )
        return WarningIngestReport(
            received=len(bulletins),
            applied=applied,
            suppressed=suppressed,
            reports=tuple(reports),
            orders=order_objs,
        )

    # ------------------------------------------------------------------
    # Confirmation
    # ------------------------------------------------------------------

    def confirm_seats(
        self,
        order_id: str | None = None,
        request_id: str | None = None,
        seat_ids: Sequence[str] | None = None,
        confirm_all_pending: bool = False,
        actor: str = "dispatcher",
    ) -> DispatchOrder:
        with self.store.begin_immediate() as conn:
            row = None
            if request_id:
                row = conn.execute("SELECT * FROM dispatch_orders WHERE request_id = ? LIMIT 1", (request_id,)).fetchone()
            if row is None and order_id:
                row = conn.execute("SELECT * FROM dispatch_orders WHERE order_id = ? LIMIT 1", (order_id,)).fetchone()
            if row is None:
                raise DispatchNotFoundError(f"dispatch order not found: {order_id!r}/{request_id!r}")
            order = self._order_from_payload(json.loads(str(row["payload_json"])))
            wanted = {str(x) for x in (seat_ids or ())}
            now_utc = _utc_now()
            confirmed_now: list[str] = []
            new_seats: list[DispatchSeat] = []
            for seat in order.seats:
                matches = confirm_all_pending or seat.seat_uid in wanted or seat.site_id in wanted
                if matches and seat.status in (SEAT_PENDING, SEAT_PROMOTED):
                    seat = replace(seat, status=SEAT_CONFIRMED, confirmed=True)
                    confirmed_now.append(seat.site_id)
                new_seats.append(seat)
            if confirmed_now:
                updated = replace(
                    order,
                    seats=tuple(new_seats),
                    status=ORDER_ALERTED if order.status == ORDER_ALERTED else order.status,
                    version=order.version + 1,
                    updated_utc=now_utc,
                )
                self._write_order_conn(conn, updated)
                self._append_event_conn(
                    conn,
                    order.order_id,
                    EVENT_SEAT_CONFIRMED,
                    {"confirmed_site_ids": confirmed_now, "requested": sorted(wanted)},
                    now_utc,
                    actor,
                )
                order = updated
            return order

    # ------------------------------------------------------------------
    # Replenishment / constrained rerank
    # ------------------------------------------------------------------

    def _evaluate_waitlist_candidate(
        self,
        order: DispatchOrder,
        entry: WaitlistEntry,
        cursor_intervals: Sequence[Any],
    ) -> tuple[WaitlistEntry, SkippedWaitlistDecision | None]:
        cfg = self.config
        # 1) Never promote a site that was withdrawn from this order.
        if entry.site_id in order.withdrawn_ids():
            return entry, SkippedWaitlistDecision(
                waitlist_id=entry.waitlist_id,
                site_id=entry.site_id,
                reason_code="WITHDRAWN_SITE_LOCKED",
                detail="site was withdrawn by a gust warning and cannot be re-added",
            )
        if entry.site_id in {s.site_id for s in order.active_seats()}:
            return entry, SkippedWaitlistDecision(
                waitlist_id=entry.waitlist_id,
                site_id=entry.site_id,
                reason_code="DUPLICATE_ACTIVE_SEAT",
                detail="site already occupies an active seat",
            )

        # 2) Half-open warning coverage (embedded telemetry + latest corrections).
        warning_dicts: list[dict[str, Any]] = [dict(w) for w in entry.shear_warnings]
        for iv in cursor_intervals:
            if hasattr(iv, "start_utc"):
                warning_dicts.append({"start_utc": iv.start_utc, "end_utc": iv.end_utc})
            elif isinstance(iv, Mapping):
                warning_dicts.append(dict(iv))
        merged, _sec, _notes = merge_half_open_intervals(warning_dicts)
        if any(iv.contains(order.launch_epoch) for iv in merged):
            return entry, SkippedWaitlistDecision(
                waitlist_id=entry.waitlist_id,
                site_id=entry.site_id,
                reason_code=REASON_WAITLIST_WARNING_COVERS,
                detail="waitlist site warning window covers launch time",
            )

        # 3) Thermal window decay ("趁热气流窗口").
        peak_src = entry.thermal_peak_utc or order.launch_time_utc
        try:
            peak_epoch, canon_peak = parse_utc_epoch(peak_src)
        except ValueError:
            peak_epoch, canon_peak = order.launch_epoch, order.launch_time_utc
        decay = compute_thermal_decay(order.launch_epoch, peak_epoch, cfg.thermal_half_life_min)
        if decay < cfg.min_thermal_decay_factor:
            return entry, SkippedWaitlistDecision(
                waitlist_id=entry.waitlist_id,
                site_id=entry.site_id,
                reason_code=REASON_WAITLIST_THERMAL_EXPIRED,
                detail=f"thermal decay {decay:.4f} below min {cfg.min_thermal_decay_factor}",
            )

        # 4) Pilot safety envelope (only when the pipeline injected a checker).
        if self.site_envelope_checker is not None and order.pilot:
            try:
                eligible, codes = self.site_envelope_checker(order.pilot, entry.to_site_dict())
            except Exception:
                eligible, codes = False, ("ENVELOPE_CHECK_ERROR",)
            if not eligible:
                return entry, SkippedWaitlistDecision(
                    waitlist_id=entry.waitlist_id,
                    site_id=entry.site_id,
                    reason_code=REASON_WAITLIST_ENVELOPE,
                    detail=";".join(codes),
                )

        replenish_score = round(
            cfg.base_score_weight * entry.score + cfg.thermal_score_weight * (entry.thermal_lift_ms * decay),
            8,
        )
        confirmed_collisions = tuple(
            c.site_id
            for c in order.confirmed_seats()
            if aspects_collide(
                entry.aspect_bucket,
                entry.wind_dir_deg,
                entry.launch_azimuth_deg,
                c.aspect_bucket,
                c.wind_dir_deg,
                c.launch_azimuth_deg,
                cfg.collision_angle_deg,
            )
        )
        updated_entry = replace(
            entry,
            thermal_decay_factor=decay,
            replenish_score=replenish_score,
            collision_with_confirmed=confirmed_collisions,
        )
        return updated_entry, None

    @staticmethod
    def _assignment_key(
        slot_to_seat: Mapping[int, DispatchSeat],
        flex_items: Sequence[DispatchSeat],
        assigned_slot: Mapping[str, int],
        ready_rank: Mapping[str, int],
        config: DispatchReplenishConfig,
    ) -> tuple[int, int, int, int]:
        ordered = [slot_to_seat[s] for s in sorted(slot_to_seat)]
        run_excess = 0
        collision_cost = 0
        run_len = 1
        for prev, cur in zip(ordered, ordered[1:]):
            if prev.aspect_bucket and cur.aspect_bucket and prev.aspect_bucket == cur.aspect_bucket:
                run_len += 1
            else:
                if run_len > config.max_consecutive_aspect:
                    run_excess += run_len - config.max_consecutive_aspect
                run_len = 1
            wind_collision = aspects_collide(
                prev.aspect_bucket, prev.wind_dir_deg, prev.launch_azimuth_deg,
                cur.aspect_bucket, cur.wind_dir_deg, cur.launch_azimuth_deg,
                config.collision_angle_deg,
            )
            if wind_collision:
                # Same-bucket adjacency is already captured by run_excess;
                # close-bearing but different-bucket pairs cost less.
                same_bucket = bool(prev.aspect_bucket and cur.aspect_bucket and prev.aspect_bucket == cur.aspect_bucket)
                collision_cost += 40 if same_bucket else 25
                if prev.status == SEAT_CONFIRMED or cur.status == SEAT_CONFIRMED:
                    collision_cost += 50
        if run_len > config.max_consecutive_aspect:
            run_excess += run_len - config.max_consecutive_aspect

        selection_rank_sum = sum(ready_rank.get(item.seat_uid, 0) for item in flex_items if item.origin == "waitlist")
        churn = 0
        for item in flex_items:
            from_slot = item.slot  # current slot before this plan
            to_slot = assigned_slot[item.seat_uid]
            if item.status == SEAT_PENDING and from_slot != to_slot:
                churn += 1
        return (run_excess, collision_cost, selection_rank_sum, churn)

    def _solve_assignment(
        self,
        order: DispatchOrder,
        flex_slots: Sequence[int],
        flex_items: Sequence[DispatchSeat],
        ready_rank: Mapping[str, int],
    ) -> dict[str, int]:
        """Assign flexible seats to flexible grid slots.

        Exhaustive over permutations for small pools (lexicographic objective:
        scatter violations -> wind collisions around locked confirmed seats ->
        thermal/score selection rank -> rearrangement churn); deterministic
        greedy fallback for large pools or partial slot coverage.
        """
        cfg = self.config
        anchor_slots = {s.slot: s for s in order.confirmed_seats()}
        flex_slot_list = list(flex_slots)
        items = list(flex_items)

        def grid_with(assignment: Mapping[str, int]) -> dict[int, DispatchSeat]:
            grid = dict(anchor_slots)
            by_uid = {it.seat_uid: it for it in items}
            for uid, slot in assignment.items():
                grid[slot] = by_uid[uid]
            return grid

        full_bijection = len(items) == len(flex_slot_list)
        if full_bijection and len(items) <= cfg.max_exhaustive_items:
            best_key: tuple[int, int, int, int] | None = None
            best_assignment: dict[str, int] = {}
            nodes = 0
            for perm in itertools.permutations(items):
                nodes += 1
                if nodes > cfg.arrangement_node_cap:
                    break
                assignment = {it.seat_uid: slot for it, slot in zip(perm, flex_slot_list)}
                key = self._assignment_key(grid_with(assignment), items, assignment, ready_rank, cfg)
                if best_key is None or key < best_key:
                    best_key = key
                    best_assignment = dict(assignment)
            if best_assignment:
                return best_assignment

        # Greedy fallback: walk slots ascending, pick the locally best item.
        remaining = sorted(items, key=lambda it: (-it.score, it.site_id, it.seat_uid))
        assignment: dict[str, int] = {}
        grid = dict(anchor_slots)
        for slot in flex_slot_list:
            if not remaining:
                break
            predecessor = None
            for back in range(slot - 1, 0, -1):
                if back in grid:
                    predecessor = grid[back]
                    break
            successor = None
            for fwd in range(slot + 1, order.target_seats + 1):
                if fwd in grid:
                    successor = grid[fwd]
                    break
            def local_cost(it: DispatchSeat) -> tuple[int, int, float, str]:
                penalties = 0
                if predecessor is not None:
                    if predecessor.aspect_bucket and it.aspect_bucket and predecessor.aspect_bucket == it.aspect_bucket:
                        penalties += 1000
                    if aspects_collide(
                        predecessor.aspect_bucket, predecessor.wind_dir_deg, predecessor.launch_azimuth_deg,
                        it.aspect_bucket, it.wind_dir_deg, it.launch_azimuth_deg, cfg.collision_angle_deg,
                    ):
                        penalties += 40
                if successor is not None and successor.status == SEAT_CONFIRMED:
                    if aspects_collide(
                        it.aspect_bucket, it.wind_dir_deg, it.launch_azimuth_deg,
                        successor.aspect_bucket, successor.wind_dir_deg, successor.launch_azimuth_deg,
                        cfg.collision_angle_deg,
                    ):
                        penalties += 50
                return (penalties, ready_rank.get(it.seat_uid, 0), -it.score, it.site_id)
            chosen = min(remaining, key=local_cost)
            remaining.remove(chosen)
            assignment[chosen.seat_uid] = slot
            grid[slot] = chosen
        return assignment

    def _build_replenish_plan(
        self,
        order: DispatchOrder,
        ready: Sequence[WaitlistEntry],
        selected: Sequence[WaitlistEntry],
    ) -> _ReplenishPlan:
        """Solve the constrained slot assignment for a chosen promotion set."""
        cfg = self.config
        active = order.active_seats()
        confirmed = order.confirmed_seats()
        flex_current = [s for s in active if s.status != SEAT_CONFIRMED]
        anchor_slots = {s.slot for s in confirmed}
        flex_slots = [slot for slot in range(1, order.target_seats + 1) if slot not in anchor_slots]
        uid_rank = {f"SEAT-{w.site_id}": idx for idx, w in enumerate(ready)}

        promo_seats: list[DispatchSeat] = []
        promo_by_wl: dict[str, DispatchSeat] = {}
        for w in selected:
            uid = f"SEAT-{w.site_id}"
            seat = DispatchSeat(
                seat_uid=uid,
                slot=0,
                site_id=w.site_id,
                site_name=w.site_name or w.site_id,
                ridge_zone=w.ridge_zone,
                terrain_type=w.terrain_type,
                aspect_bucket=w.aspect_bucket,
                launch_azimuth_deg=w.launch_azimuth_deg,
                wind_dir_deg=w.wind_dir_deg,
                wind_speed_ms=w.wind_speed_ms,
                turbulence_idx=w.turbulence_idx,
                min_wing_rating=w.min_wing_rating,
                thermal_peak_utc=w.thermal_peak_utc,
                thermal_lift_ms=w.thermal_lift_ms,
                score=w.score,
                status=SEAT_PROMOTED,
                origin="waitlist",
                confirmed=False,
                collision_notes=tuple(REASON_ASPECT_COLLISION_CONFIRMED for _ in w.collision_with_confirmed),
                reason_codes=(REASON_OK,),
                extra={"raw": w.to_site_dict(), "replenish_score": w.replenish_score, "thermal_decay": w.thermal_decay_factor},
            )
            promo_seats.append(seat)
            promo_by_wl[w.waitlist_id] = seat

        flex_items = list(flex_current) + promo_seats
        assignment = self._solve_assignment(order, flex_slots, flex_items, uid_rank)

        updated_flex: list[DispatchSeat] = []
        moves: list[RerankMove] = []
        for seat in flex_items:
            to_slot = assignment.get(seat.seat_uid)
            if to_slot is None:
                to_slot = seat.slot or (flex_slots[0] if flex_slots else seat.slot)
            from_slot = seat.slot
            moved = seat.status == SEAT_PENDING and from_slot is not None and from_slot != to_slot
            notes = list(seat.collision_notes)
            reason_codes = list(seat.reason_codes)
            if moved:
                notes.append(REASON_ASPECT_SCATTER_REBALANCE)
                reason_codes.append(REASON_ASPECT_SCATTER_REBALANCE)
                if any(
                    aspects_collide(
                        seat.aspect_bucket, seat.wind_dir_deg, seat.launch_azimuth_deg,
                        c.aspect_bucket, c.wind_dir_deg, c.launch_azimuth_deg, cfg.collision_angle_deg,
                    )
                    for c in confirmed
                ):
                    reason_codes.append(REASON_COLLISION_AVOIDANCE)
                moves.append(
                    RerankMove(
                        seat_uid=seat.seat_uid,
                        site_id=seat.site_id,
                        from_slot=from_slot,
                        to_slot=int(to_slot),
                        reason_codes=tuple(dict.fromkeys(reason_codes)),
                    )
                )
            updated_flex.append(
                replace(
                    seat,
                    slot=int(to_slot),
                    reranked=moved or seat.reranked,
                    previous_slot=from_slot if seat.status == SEAT_PENDING else seat.previous_slot,
                    collision_notes=tuple(dict.fromkeys(notes)),
                    reason_codes=tuple(dict.fromkeys(reason_codes)),
                )
            )

        all_active_seats = list(confirmed) + updated_flex
        all_active_seats.sort(key=lambda s: (s.slot, s.seat_uid))
        ranked_seats = tuple(replace(s, rank=i + 1) for i, s in enumerate(all_active_seats))

        slot_to_seat = {s.slot: s for s in ranked_seats}
        ordered_lineup = [slot_to_seat[slot] for slot in sorted(slot_to_seat)]
        promo_decisions: list[PromotionDecision] = []
        wl_updates: dict[str, WaitlistEntry] = {}
        adjacent_bad: list[str] = []
        for w in selected:
            seat = promo_by_wl[w.waitlist_id]
            final_seat = next(s for s in ranked_seats if s.seat_uid == seat.seat_uid)
            idx = ordered_lineup.index(final_seat)
            neighbors: list[DispatchSeat] = []
            if idx > 0:
                neighbors.append(ordered_lineup[idx - 1])
            if idx + 1 < len(ordered_lineup):
                neighbors.append(ordered_lineup[idx + 1])
            colliding_confirmed_neighbor = any(
                n.status == SEAT_CONFIRMED
                and n.site_id in w.collision_with_confirmed
                and aspects_collide(
                    w.aspect_bucket, w.wind_dir_deg, w.launch_azimuth_deg,
                    n.aspect_bucket, n.wind_dir_deg, n.launch_azimuth_deg,
                    cfg.collision_angle_deg,
                )
                for n in neighbors
            )
            if w.collision_with_confirmed:
                resolution = REASON_PROMOTED_ADJACENT if colliding_confirmed_neighbor else REASON_PROMOTED_SEPARATED
            else:
                resolution = REASON_OK
            if resolution == REASON_PROMOTED_ADJACENT:
                adjacent_bad.append(w.waitlist_id)
            codes = (resolution,) if resolution != REASON_OK else (REASON_OK,)
            promo_decisions.append(
                PromotionDecision(
                    waitlist_id=w.waitlist_id,
                    site_id=w.site_id,
                    seat_uid=final_seat.seat_uid,
                    slot=final_seat.slot,
                    rank=final_seat.rank,
                    replenish_score=w.replenish_score,
                    thermal_decay_factor=w.thermal_decay_factor,
                    collision_with_confirmed=w.collision_with_confirmed,
                    resolution=resolution,
                    reason_codes=codes,
                )
            )
            wl_updates[w.waitlist_id] = replace(
                w,
                status=WAITLIST_PROMOTED,
                promoted_seat_uid=final_seat.seat_uid,
                skip_reason="",
            )

        return _ReplenishPlan(
            ranked_seats=ranked_seats,
            moves=tuple(moves),
            promo_decisions=tuple(promo_decisions),
            wl_updates=wl_updates,
            assignment=assignment,
            adjacent_collision_wl_ids=tuple(adjacent_bad),
        )

    def replenish(
        self,
        order_id: str | None = None,
        request_id: str | None = None,
        *,
        max_promotions: int | None = None,
        actor: str = "dispatcher",
        note: str = "",
    ) -> ReplenishReport:
        with self.store.begin_immediate() as conn:
            row = None
            if request_id:
                row = conn.execute("SELECT * FROM dispatch_orders WHERE request_id = ? LIMIT 1", (request_id,)).fetchone()
            if row is None and order_id:
                row = conn.execute("SELECT * FROM dispatch_orders WHERE order_id = ? LIMIT 1", (order_id,)).fetchone()
            if row is None:
                raise DispatchNotFoundError(f"dispatch order not found: {order_id!r}/{request_id!r}")
            order = self._order_from_payload(json.loads(str(row["payload_json"])))

            cursor_rows = conn.execute(
                "SELECT warning_id, latest_payload_json FROM dispatch_warning_cursors WHERE order_id = ?",
                (order.order_id,),
            ).fetchall()
            cursor_intervals: list[Any] = []
            for cr in cursor_rows:
                try:
                    latest = json.loads(str(cr["latest_payload_json"]))
                except (ValueError, TypeError):
                    continue
                if isinstance(latest, Mapping):
                    cursor_intervals.extend(latest.get("intervals", ()) or ())

            cfg = self.config
            previous_active = order.active_seats()
            prev_count = len(previous_active)
            withdrawn_ids = set(order.withdrawn_ids())

            # Evaluate every waiting entry.
            evaluated: list[WaitlistEntry] = []
            skipped: list[SkippedWaitlistDecision] = []
            for entry in order.waitlist:
                if entry.status == WAITLIST_PROMOTED:
                    evaluated.append(entry)
                    continue
                updated_entry, skip = self._evaluate_waitlist_candidate(order, entry, cursor_intervals)
                evaluated.append(updated_entry)
                if skip is not None:
                    skipped.append(skip)

            skip_by_id = {s.waitlist_id: s for s in skipped}
            ready = [
                w for w in evaluated
                if w.status == WAITLIST_WAITING and w.waitlist_id not in skip_by_id
            ]
            ready.sort(key=lambda w: (-w.replenish_score, -w.score, w.site_id, w.waitlist_id))

            confirmed = order.confirmed_seats()
            holes = max(0, order.target_seats - prev_count)
            want_promotions = holes if max_promotions is None else max(0, min(holes, int(max_promotions)))
            selected: list[WaitlistEntry] = list(ready[:want_promotions])
            swap_out_reasons: dict[str, str] = {}

            # Collision resolution loop: if the constrained arrangement leaves a
            # promoted candidate unavoidably adjacent (wind-aspect collision)
            # with a locked confirmed seat, swap it for the best collision-free
            # waitlist candidate.  Confirmed seats are never moved.
            plan = self._build_replenish_plan(order, ready, selected)
            for _swap_round in range(6):
                bad_ids = list(plan.adjacent_collision_wl_ids)
                if not bad_ids:
                    break
                selected_ids_now = {w.waitlist_id for w in selected}
                clean_pool = [
                    w for w in ready
                    if w.waitlist_id not in selected_ids_now and not w.collision_with_confirmed
                ]
                if not clean_pool:
                    break
                bad_id = bad_ids[0]
                swap_out = next((w for w in selected if w.waitlist_id == bad_id), None)
                swap_in = clean_pool[0]
                if swap_out is None:
                    break
                selected.remove(swap_out)
                selected.append(swap_in)
                swap_out_reasons[swap_out.waitlist_id] = (
                    REASON_ASPECT_COLLISION_CONFIRMED
                    + ": replaced by collision-free waitlist candidate to protect confirmed seat"
                )
                plan = self._build_replenish_plan(order, ready, selected)

            ranked_seats = plan.ranked_seats
            moves = plan.moves
            promo_decisions = plan.promo_decisions
            promoted_wl_updates = plan.wl_updates
            selected_ids = {w.waitlist_id for w in selected}

            # Deferred ready candidates (queue behind higher thermal scores,
            # or displaced by the collision-resolution swap).
            deferred: list[SkippedWaitlistDecision] = []
            for w in ready:
                if w.waitlist_id in selected_ids:
                    continue
                if w.waitlist_id in swap_out_reasons:
                    deferred.append(
                        SkippedWaitlistDecision(
                            waitlist_id=w.waitlist_id,
                            site_id=w.site_id,
                            reason_code=REASON_ASPECT_COLLISION_CONFIRMED,
                            detail=swap_out_reasons[w.waitlist_id],
                            collision_with_confirmed=w.collision_with_confirmed,
                        )
                    )
                else:
                    deferred.append(
                        SkippedWaitlistDecision(
                            waitlist_id=w.waitlist_id,
                            site_id=w.site_id,
                            reason_code=REASON_QUEUE_BEHIND_HIGHER_SCORE,
                            detail=f"vacancies={want_promotions}; ranked by thermal replenish score",
                            collision_with_confirmed=w.collision_with_confirmed,
                        )
                    )

            # Persist updated waitlist states.
            new_waitlist: list[WaitlistEntry] = []
            for w in evaluated:
                if w.waitlist_id in promoted_wl_updates:
                    new_waitlist.append(promoted_wl_updates[w.waitlist_id])
                elif w.waitlist_id in skip_by_id:
                    decision = skip_by_id[w.waitlist_id]
                    new_waitlist.append(replace(w, status=WAITLIST_SKIPPED, skip_reason=decision.reason_code, detail=decision.detail))
                else:
                    new_waitlist.append(w)

            filled = len(selected)
            unfilled = max(0, holes - filled)
            changed = filled > 0 or bool(moves)
            reason_codes: list[str] = []
            if filled:
                reason_codes.append("REPLENISHED_FROM_WAITLIST")
            if moves:
                reason_codes.append("PENDING_SEATS_RERANKED")
            if any(d.collision_with_confirmed for d in promo_decisions):
                reason_codes.append(REASON_ASPECT_COLLISION_CONFIRMED)
            if unfilled:
                reason_codes.append("UNFILLED_VACANCY")
            if not changed:
                reason_codes.append("REPLENISH_NO_VACANCY_OR_MOVE")

            now_utc = _utc_now()
            new_status = ORDER_REPLENISHED if changed else order.status
            updated_order = replace(
                order,
                seats=tuple(ranked_seats),
                waitlist=tuple(new_waitlist),
                status=new_status,
                version=order.version + 1 if changed else order.version,
                updated_utc=now_utc if changed else order.updated_utc,
            )
            if changed:
                self._write_order_conn(conn, updated_order)
                if moves:
                    self._append_event_conn(
                        conn,
                        order.order_id,
                        EVENT_SEATS_RERANKED,
                        {
                            "moves": [m.to_dict() for m in moves],
                            "locked_confirmed_ids": [c.site_id for c in confirmed],
                            "strategy": "constrained_slot_assignment; confirmed seats pinned",
                        },
                        now_utc,
                        actor,
                    )
                self._append_event_conn(
                    conn,
                    order.order_id,
                    EVENT_REPLENISHED,
                    {
                        "filled_count": filled,
                        "vacancy_count": holes,
                        "unfilled_slots": unfilled,
                        "promoted_ids": [p.site_id for p in promo_decisions],
                        "reranked_ids": [m.site_id for m in moves],
                        "locked_confirmed_ids": [c.site_id for c in confirmed],
                        "skipped": [s.to_dict() for s in skipped],
                        "note": note,
                    },
                    now_utc,
                    actor,
                )

            rerankable_pending = tuple(
                s.site_id for s in order.seats if s.status in (SEAT_PENDING, SEAT_PROMOTED)
            )
            report = ReplenishReport(
                order_id=order.order_id,
                request_id=order.request_id,
                status=updated_order.status,
                target_seats=order.target_seats,
                previous_active_count=prev_count,
                active_count=len(ranked_seats),
                filled_count=filled,
                vacancy_count=holes,
                unfilled_slots=unfilled,
                locked_confirmed_ids=tuple(c.site_id for c in confirmed),
                rerankable_pending_ids=rerankable_pending,
                reranked_seats=tuple(moves),
                promoted=tuple(promo_decisions),
                skipped_waitlist=tuple(skipped),
                deferred_waitlist=tuple(deferred),
                reason_codes=tuple(reason_codes),
                order=updated_order,
            )
            return report

    # ------------------------------------------------------------------
    # Convenience facades used by the HTTP layer / pipeline
    # ------------------------------------------------------------------

    def issue_from_pipeline_bundle(
        self,
        body: Mapping[str, Any],
        *,
        seats: Sequence[Mapping[str, Any]],
        waitlist: Sequence[Mapping[str, Any]] | None = None,
        launch_time_utc: str,
        pilot: Mapping[str, Any] | None = None,
        config_hash: str = "",
    ) -> IssueReceipt:
        """Build an issue payload from a completed ranking pipeline bundle."""
        payload = dict(body)
        payload.setdefault("seats", list(seats))
        if waitlist is not None:
            payload.setdefault("waitlist", list(waitlist))
        payload.setdefault("launch_time_utc", launch_time_utc)
        if pilot is not None:
            payload.setdefault("pilot", dict(pilot))
        if config_hash:
            payload.setdefault("config_hash", config_hash)
        return self.issue_order(payload)

    # ------------------------------------------------------------------
    # Compatibility aliases for alternative caller naming conventions
    # ------------------------------------------------------------------

    create_order = issue_order
    submit_order = issue_order
    issue_dispatch = issue_order
    apply_warning = ingest_warnings
    ingest_warning = ingest_warnings
    add_warning = ingest_warnings
    backfill = replenish
    fill_seats = replenish
    rerank_for_thermal_window = replenish
    get_order_by_request = lambda self, request_id: self.get_order(request_id=request_id)  # noqa: E731
