"""Takeoff dispatch order lifecycle contracts.

A dispatch order (排单) is an immutable issued lineup snapshot plus a mutable
current lineup.  Seats carry an explicit confirmation state:

* ``confirmed``  - 已确认安全席位：任何补位/重排都不得移动或替换；
* ``pending``    - 待确认席位：允许调度系统在补位时重排；
* ``promoted``   - 由候补名单补位进入的席位（尚未确认，可参与后续重排）；
* ``withdrawn``  - 被晚到阵风预警按半开窗口 [start, end) 撤下的场地席位。

The original issued order is always retained (``original_seats`` + event log),
so a withdrawn site disappears from the *current* lineup but the original
order remains queryable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

# ---------------------------------------------------------------------------
# Seat / order lifecycle statuses
# ---------------------------------------------------------------------------

SEAT_CONFIRMED = "confirmed"
SEAT_PENDING = "pending"
SEAT_PROMOTED = "promoted"
SEAT_WITHDRAWN = "withdrawn"

ACTIVE_SEAT_STATUSES = (SEAT_CONFIRMED, SEAT_PENDING, SEAT_PROMOTED)
LOCKED_SEAT_STATUSES = (SEAT_CONFIRMED,)

ORDER_ISSUED = "issued"
ORDER_ALERTED = "alerted"
ORDER_REPLENISHED = "replenished"
ORDER_CLOSED = "closed"

WAITLIST_WAITING = "waiting"
WAITLIST_PROMOTED = "promoted"
WAITLIST_SKIPPED = "skipped"

# ---------------------------------------------------------------------------
# Audit event types
# ---------------------------------------------------------------------------

EVENT_ORDER_ISSUED = "ORDER_ISSUED"
EVENT_ORDER_RETRY_REPLAY = "ORDER_RETRY_REPLAY"
EVENT_WARNING_RECEIVED = "WARNING_RECEIVED"
EVENT_WARNING_STALE_SUPPRESSED = "WARNING_STALE_SUPPRESSED"
EVENT_WARNING_DUPLICATE_SUPPRESSED = "WARNING_DUPLICATE_SUPPRESSED"
EVENT_SITE_WITHDRAWN = "SITE_WITHDRAWN"
EVENT_SEAT_CONFIRMED = "SEAT_CONFIRMED"
EVENT_REPLENISHED = "REPLENISHED"
EVENT_SEATS_RERANKED = "SEATS_RERANKED"

# ---------------------------------------------------------------------------
# Reason codes (extended in the shared SPEC code table)
# ---------------------------------------------------------------------------

REASON_OK = "OK"
REASON_GUST_COVERS_LAUNCH = "GUST_WARNING_COVERS_LAUNCH"
REASON_SHEAR_WINDOW_EXCLUDED = "SHEAR_WINDOW_EXCLUDED"
REASON_STALE_WARNING_REVISION = "STALE_WARNING_REVISION"
REASON_DUPLICATE_WARNING_REVISION = "DUPLICATE_WARNING_REVISION"
REASON_WARNING_NOT_COVERING = "WARNING_NOT_COVERING_LAUNCH"
REASON_NO_MATCHING_ORDER = "NO_MATCHING_DISPATCH_ORDER"
REASON_WARNING_SITE_REQUIRED = "WARNING_SITE_REQUIRED"
REASON_ASPECT_COLLISION_CONFIRMED = "ASPECT_COLLISION_WITH_CONFIRMED_SEAT"
REASON_ASPECT_SCATTER_REBALANCE = "ASPECT_SCATTER_REBALANCE"
REASON_COLLISION_AVOIDANCE = "COLLISION_AVOIDANCE_RERANK"
REASON_PROMOTED_SEPARATED = "PROMOTED_WITH_COLLISION_SEPARATED"
REASON_PROMOTED_ADJACENT = "PROMOTED_COLLISION_ADJACENT_UNAVOIDABLE"
REASON_WAITLIST_WARNING_COVERS = "WAITLIST_WARNING_COVERS_LAUNCH"
REASON_WAITLIST_THERMAL_EXPIRED = "WAITLIST_THERMAL_WINDOW_EXPIRED"
REASON_WAITLIST_ENVELOPE = "WAITLIST_OUTSIDE_PILOT_ENVELOPE"
REASON_QUEUE_BEHIND_HIGHER_SCORE = "QUEUE_BEHIND_HIGHER_SCORE"
REASON_UNFILLED_SHORTAGE = "UNFILLED_WAITLIST_SHORTAGE"

_SEAT_STATUS_ALIASES: dict[str, str] = {
    "confirmed": SEAT_CONFIRMED,
    "confirm": SEAT_CONFIRMED,
    "locked": SEAT_CONFIRMED,
    "confirmed_seat": SEAT_CONFIRMED,
    "已确认": SEAT_CONFIRMED,
    "已确认席位": SEAT_CONFIRMED,
    "pending": SEAT_PENDING,
    "unconfirmed": SEAT_PENDING,
    "tentative": SEAT_PENDING,
    "待确认": SEAT_PENDING,
    "待确认席位": SEAT_PENDING,
    "waiting_confirmation": SEAT_PENDING,
    "promoted": SEAT_PROMOTED,
    "waitlist_promoted": SEAT_PROMOTED,
    "候补补位": SEAT_PROMOTED,
    "withdrawn": SEAT_WITHDRAWN,
    "removed": SEAT_WITHDRAWN,
    "revoked": SEAT_WITHDRAWN,
    "撤下": SEAT_WITHDRAWN,
    "已撤下": SEAT_WITHDRAWN,
    "已撤场": SEAT_WITHDRAWN,
}


def normalize_seat_status(raw: Any, *, confirmed_flag: bool | None = None) -> str:
    """Map free-form status/confirmation values onto the seat state vocabulary."""
    if confirmed_flag is True:
        return SEAT_CONFIRMED
    if confirmed_flag is False and raw is None:
        return SEAT_PENDING
    if raw is None:
        return SEAT_PENDING
    key = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    if key in _SEAT_STATUS_ALIASES:
        return _SEAT_STATUS_ALIASES[key]
    # Chinese values may survive lower() unchanged; try the raw cleaned form too.
    cleaned = str(raw).strip()
    return _SEAT_STATUS_ALIASES.get(cleaned, SEAT_PENDING)


@dataclass(frozen=True)
class DispatchSeat:
    """One seat (launch slot at a site) inside a dispatch order."""

    seat_uid: str
    slot: int
    site_id: str
    site_name: str = ""
    ridge_zone: str = ""
    terrain_type: str = ""
    aspect_bucket: str = ""
    launch_azimuth_deg: float = 0.0
    wind_dir_deg: float | None = None
    wind_speed_ms: float = 0.0
    turbulence_idx: float = 0.0
    min_wing_rating: str = "EN-A"
    thermal_peak_utc: str = ""
    thermal_lift_ms: float = 0.0
    score: float = 0.0
    status: str = SEAT_PENDING
    origin: str = "initial"  # initial | waitlist
    confirmed: bool = False
    rank: int = 0  # dense display rank in the current active lineup (1-based)
    reranked: bool = False
    previous_slot: int | None = None
    collision_notes: tuple[str, ...] = field(default_factory=tuple)
    reason_codes: tuple[str, ...] = field(default_factory=tuple)
    withdrawn_warning_id: str = ""
    withdrawn_revision: int | None = None
    withdrawn_utc: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def is_active(self) -> bool:
        return self.status in ACTIVE_SEAT_STATUSES

    def is_locked(self) -> bool:
        return self.status == SEAT_CONFIRMED

    def to_site_dict(self) -> dict[str, Any]:
        """Reconstruct a site-telemetry dict compatible with pilot envelope checks."""
        site = {
            "site_id": self.site_id,
            "site_name": self.site_name or self.site_id,
            "ridge_zone": self.ridge_zone,
            "terrain_type": self.terrain_type,
            "aspect_bucket": self.aspect_bucket,
            "launch_azimuth_deg": self.launch_azimuth_deg,
            "wind_dir_deg": self.wind_dir_deg if self.wind_dir_deg is not None else self.launch_azimuth_deg,
            "wind_speed_ms": self.wind_speed_ms,
            "turbulence_idx": self.turbulence_idx,
            "min_wing_rating": self.min_wing_rating,
            "thermal_peak_utc": self.thermal_peak_utc,
            "thermal_lift_ms": self.thermal_lift_ms,
        }
        if isinstance(self.extra, dict):
            raw = self.extra.get("raw")
            if isinstance(raw, dict):
                merged = dict(raw)
                merged.update({k: v for k, v in site.items() if v not in (None, "")})
                return merged
        return site

    def to_dict(self) -> dict[str, Any]:
        return {
            "seat_uid": self.seat_uid,
            "slot": self.slot,
            "position": self.rank or self.slot,
            "rank": self.rank or self.slot,
            "site_id": self.site_id,
            "site_name": self.site_name,
            "ridge_zone": self.ridge_zone,
            "terrain_type": self.terrain_type,
            "aspect_bucket": self.aspect_bucket,
            "launch_azimuth_deg": self.launch_azimuth_deg,
            "wind_dir_deg": self.wind_dir_deg,
            "wind_speed_ms": self.wind_speed_ms,
            "turbulence_idx": self.turbulence_idx,
            "min_wing_rating": self.min_wing_rating,
            "thermal_peak_utc": self.thermal_peak_utc,
            "thermal_lift_ms": self.thermal_lift_ms,
            "score": self.score,
            "status": self.status,
            "confirmation": "confirmed" if self.confirmed else "pending",
            "origin": self.origin,
            "confirmed": self.confirmed,
            "reranked": self.reranked,
            "previous_slot": self.previous_slot,
            "collision_notes": list(self.collision_notes),
            "reason_codes": list(self.reason_codes),
            "withdrawn_warning_id": self.withdrawn_warning_id,
            "withdrawn_revision": self.withdrawn_revision,
            "withdrawn_utc": self.withdrawn_utc,
        }


@dataclass(frozen=True)
class WaitlistEntry:
    """A waitlisted (候补) candidate site waiting for a dispatch vacancy."""

    waitlist_id: str
    site_id: str
    site_name: str = ""
    ridge_zone: str = ""
    terrain_type: str = ""
    aspect_bucket: str = ""
    launch_azimuth_deg: float = 0.0
    wind_dir_deg: float | None = None
    wind_speed_ms: float = 0.0
    turbulence_idx: float = 0.0
    min_wing_rating: str = "EN-A"
    thermal_peak_utc: str = ""
    thermal_lift_ms: float = 0.0
    score: float = 0.0
    status: str = WAITLIST_WAITING
    waitlist_rank: int = 0
    thermal_decay_factor: float = 0.0
    replenish_score: float = 0.0
    promoted_seat_uid: str = ""
    collision_with_confirmed: tuple[str, ...] = field(default_factory=tuple)
    skip_reason: str = ""
    detail: str = ""
    shear_warnings: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    extra: dict[str, Any] = field(default_factory=dict)

    def to_site_dict(self) -> dict[str, Any]:
        site = {
            "site_id": self.site_id,
            "site_name": self.site_name or self.site_id,
            "ridge_zone": self.ridge_zone,
            "terrain_type": self.terrain_type,
            "aspect_bucket": self.aspect_bucket,
            "launch_azimuth_deg": self.launch_azimuth_deg,
            "wind_dir_deg": self.wind_dir_deg if self.wind_dir_deg is not None else self.launch_azimuth_deg,
            "wind_speed_ms": self.wind_speed_ms,
            "turbulence_idx": self.turbulence_idx,
            "min_wing_rating": self.min_wing_rating,
            "thermal_peak_utc": self.thermal_peak_utc,
            "thermal_lift_ms": self.thermal_lift_ms,
            "shear_warnings": list(self.shear_warnings),
        }
        if isinstance(self.extra, dict):
            raw = self.extra.get("raw")
            if isinstance(raw, dict):
                merged = dict(raw)
                merged.update({k: v for k, v in site.items() if v not in (None, "")})
                return merged
        return site

    def to_dict(self) -> dict[str, Any]:
        return {
            "waitlist_id": self.waitlist_id,
            "site_id": self.site_id,
            "site_name": self.site_name,
            "ridge_zone": self.ridge_zone,
            "terrain_type": self.terrain_type,
            "aspect_bucket": self.aspect_bucket,
            "launch_azimuth_deg": self.launch_azimuth_deg,
            "wind_dir_deg": self.wind_dir_deg,
            "wind_speed_ms": self.wind_speed_ms,
            "turbulence_idx": self.turbulence_idx,
            "min_wing_rating": self.min_wing_rating,
            "thermal_peak_utc": self.thermal_peak_utc,
            "thermal_lift_ms": self.thermal_lift_ms,
            "score": self.score,
            "status": self.status,
            "waitlist_rank": self.waitlist_rank,
            "thermal_decay_factor": self.thermal_decay_factor,
            "replenish_score": self.replenish_score,
            "promoted_seat_uid": self.promoted_seat_uid,
            "collision_with_confirmed": list(self.collision_with_confirmed),
            "skip_reason": self.skip_reason,
            "detail": self.detail,
            "shear_warnings": list(self.shear_warnings),
        }


@dataclass(frozen=True)
class DispatchEvent:
    seq_id: int
    order_id: str
    event_type: str
    created_utc: str
    actor: str
    payload: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_id": self.seq_id,
            "order_id": self.order_id,
            "event_type": self.event_type,
            "created_utc": self.created_utc,
            "actor": self.actor,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class WarningItemReport:
    """Arbitration result for one normalized warning bulletin."""

    warning_id: str
    revision: int | None
    order_id: str
    applied: bool
    reason_code: str
    covers_launch: bool = False
    target_site_ids: tuple[str, ...] = ()
    withdrawn_site_ids: tuple[str, ...] = ()
    already_withdrawn_site_ids: tuple[str, ...] = ()
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "warning_id": self.warning_id,
            "revision": self.revision,
            "order_id": self.order_id,
            "applied": self.applied,
            "reason_code": self.reason_code,
            "covers_launch": self.covers_launch,
            "target_site_ids": list(self.target_site_ids),
            "withdrawn_site_ids": list(self.withdrawn_site_ids),
            "already_withdrawn_site_ids": list(self.already_withdrawn_site_ids),
            "detail": self.detail,
        }


@dataclass(frozen=True)
class WarningIngestReport:
    """Aggregate result of ingesting one or many gust-warning bulletins."""

    received: int
    applied: int
    suppressed: int
    reports: tuple[WarningItemReport, ...]
    orders: tuple["DispatchOrder", ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "received": self.received,
            "applied": self.applied,
            "suppressed": self.suppressed,
            "reports": [r.to_dict() for r in self.reports],
            "orders": [o.to_dict() for o in self.orders],
        }


@dataclass(frozen=True)
class RerankMove:
    seat_uid: str
    site_id: str
    from_slot: int | None
    to_slot: int
    reason_codes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seat_uid": self.seat_uid,
            "site_id": self.site_id,
            "from_slot": self.from_slot,
            "to_slot": self.to_slot,
            "from_position": self.from_slot,
            "to_position": self.to_slot,
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True)
class PromotionDecision:
    waitlist_id: str
    site_id: str
    seat_uid: str
    slot: int
    rank: int
    replenish_score: float
    thermal_decay_factor: float
    collision_with_confirmed: tuple[str, ...]
    resolution: str
    reason_codes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "waitlist_id": self.waitlist_id,
            "site_id": self.site_id,
            "seat_uid": self.seat_uid,
            "slot": self.slot,
            "position": self.rank,
            "rank": self.rank,
            "replenish_score": self.replenish_score,
            "thermal_decay_factor": self.thermal_decay_factor,
            "collision_with_confirmed": list(self.collision_with_confirmed),
            "resolution": self.resolution,
            "reason_codes": list(self.reason_codes),
        }


@dataclass(frozen=True)
class SkippedWaitlistDecision:
    waitlist_id: str
    site_id: str
    reason_code: str
    detail: str = ""
    collision_with_confirmed: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "waitlist_id": self.waitlist_id,
            "site_id": self.site_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "collision_with_confirmed": list(self.collision_with_confirmed),
        }


@dataclass(frozen=True)
class ReplenishReport:
    """Result of a thermal-window backfill / constrained pending rerank."""

    order_id: str
    request_id: str
    status: str
    target_seats: int
    previous_active_count: int
    active_count: int
    filled_count: int
    vacancy_count: int
    unfilled_slots: int
    locked_confirmed_ids: tuple[str, ...]
    rerankable_pending_ids: tuple[str, ...]
    reranked_seats: tuple[RerankMove, ...]
    promoted: tuple[PromotionDecision, ...]
    skipped_waitlist: tuple[SkippedWaitlistDecision, ...]
    deferred_waitlist: tuple[SkippedWaitlistDecision, ...]
    reason_codes: tuple[str, ...]
    order: "DispatchOrder"

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "request_id": self.request_id,
            "status": self.status,
            "target_seats": self.target_seats,
            "previous_active_count": self.previous_active_count,
            "active_count": self.active_count,
            "filled_count": self.filled_count,
            "vacancy_count": self.vacancy_count,
            "unfilled_slots": self.unfilled_slots,
            "locked_confirmed_ids": list(self.locked_confirmed_ids),
            "protected_confirmed_ids": list(self.locked_confirmed_ids),
            "rerankable_pending_ids": list(self.rerankable_pending_ids),
            "reranked_seats": [m.to_dict() for m in self.reranked_seats],
            "reranked_ids": [m.site_id for m in self.reranked_seats],
            "promoted": [p.to_dict() for p in self.promoted],
            "promoted_ids": [p.site_id for p in self.promoted],
            "skipped_waitlist": [s.to_dict() for s in self.skipped_waitlist],
            "deferred_waitlist": [s.to_dict() for s in self.deferred_waitlist],
            "collision_decisions": [
                p.to_dict() for p in self.promoted if p.collision_with_confirmed
            ],
            "reason_codes": list(self.reason_codes),
            "order": self.order.to_dict(),
        }


@dataclass(frozen=True)
class DispatchOrder:
    """Aggregate root for one dispatch request (排单)."""

    order_id: str
    request_id: str
    launch_time_utc: str
    launch_epoch: float
    target_seats: int
    status: str = ORDER_ISSUED
    actor: str = "dispatcher"
    config_hash: str = ""
    pilot: dict[str, Any] = field(default_factory=dict)
    seats: tuple[DispatchSeat, ...] = ()  # current active lineup (slot grid)
    original_seats: tuple[DispatchSeat, ...] = ()  # immutable issued snapshot
    withdrawn_seats: tuple[DispatchSeat, ...] = ()
    waitlist: tuple[WaitlistEntry, ...] = ()
    bulletins: dict[str, dict[str, Any]] = field(default_factory=dict)
    created_utc: str = ""
    updated_utc: str = ""
    version: int = 1

    def active_seats(self) -> tuple[DispatchSeat, ...]:
        return tuple(s for s in self.seats if s.is_active())

    def confirmed_seats(self) -> tuple[DispatchSeat, ...]:
        return tuple(s for s in self.seats if s.status == SEAT_CONFIRMED)

    def pending_seats(self) -> tuple[DispatchSeat, ...]:
        return tuple(s for s in self.seats if s.status in (SEAT_PENDING, SEAT_PROMOTED))

    def withdrawn_ids(self) -> tuple[str, ...]:
        return tuple(s.site_id for s in self.withdrawn_seats)

    def to_dict(self, events: Sequence[DispatchEvent] | None = None) -> dict[str, Any]:
        active = sorted(self.active_seats(), key=lambda s: (s.slot, s.seat_uid))
        active_dicts: list[dict[str, Any]] = []
        for dense_rank, seat in enumerate(active, 1):
            seat_dict = seat.to_dict()
            seat_dict["position"] = dense_rank
            seat_dict["rank"] = dense_rank
            active_dicts.append(seat_dict)
        return {
            "order_id": self.order_id,
            "request_id": self.request_id,
            "status": self.status,
            "actor": self.actor,
            "config_hash": self.config_hash,
            "version": self.version,
            "launch_time_utc": self.launch_time_utc,
            "launch_epoch": self.launch_epoch,
            "target_seats": self.target_seats,
            "active_seat_count": len(active),
            "seat_count": len(active),
            "vacancy_count": max(0, self.target_seats - len(active)),
            "created_utc": self.created_utc,
            "updated_utc": self.updated_utc,
            "pilot": dict(self.pilot),
            "seats": active_dicts,
            "current_seats": active_dicts,
            "lineup": active_dicts,
            "original_seats": [s.to_dict() for s in sorted(self.original_seats, key=lambda s: s.slot)],
            "original_order": {
                "order_id": self.order_id,
                "request_id": self.request_id,
                "launch_time_utc": self.launch_time_utc,
                "target_seats": self.target_seats,
                "seats": [s.to_dict() for s in sorted(self.original_seats, key=lambda s: s.slot)],
            },
            "withdrawn_seats": [s.to_dict() for s in self.withdrawn_seats],
            "withdrawn_site_ids": list(self.withdrawn_ids()),
            "waitlist": [w.to_dict() for w in self.waitlist],
            "waitlist_entries": [w.to_dict() for w in self.waitlist],
            "warning_cursors": {
                wid: int(meta.get("max_revision", 0)) for wid, meta in self.bulletins.items()
            },
            "events": [e.to_dict() for e in (events or ())],
        }


@dataclass(frozen=True)
class IssueReceipt:
    order: DispatchOrder
    replayed: bool
    created: bool

    def to_dict(self, events: Sequence[DispatchEvent] | None = None) -> dict[str, Any]:
        data = self.order.to_dict(events=events)
        data["replayed"] = self.replayed
        data["created"] = self.created
        data["idempotent"] = True
        return data
