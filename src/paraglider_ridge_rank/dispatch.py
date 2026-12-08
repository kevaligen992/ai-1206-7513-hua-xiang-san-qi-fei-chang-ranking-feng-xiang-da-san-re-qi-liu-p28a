"""Top-level facade for the takeoff dispatch order interface.

The canonical implementation lives in
:mod:`paraglider_ridge_rank.dispatch_orders`; this module re-exports its
public surface so callers can import either location.
"""

from __future__ import annotations

from paraglider_ridge_rank.dispatch_orders import (
    ACTIVE_SEAT_STATUSES,
    DispatchEvent,
    DispatchNotFoundError,
    DispatchOrder,
    DispatchOrderError,
    DispatchOrderManager,
    DispatchOrderService,
    DispatchReplenishConfig,
    DispatchSeat,
    DispatchService,
    DispatchValidationError,
    IssueReceipt,
    PromotionDecision,
    RerankMove,
    ReplenishReport,
    SEAT_CONFIRMED,
    SEAT_PENDING,
    SEAT_PROMOTED,
    SEAT_WITHDRAWN,
    SkippedWaitlistDecision,
    WaitlistEntry,
    WarningIngestReport,
    WarningItemReport,
    aspects_collide,
    extract_dispatch_request_id,
    normalize_seat_status,
)

__all__ = [
    "ACTIVE_SEAT_STATUSES",
    "DispatchEvent",
    "DispatchNotFoundError",
    "DispatchOrder",
    "DispatchOrderError",
    "DispatchOrderManager",
    "DispatchOrderService",
    "DispatchReplenishConfig",
    "DispatchSeat",
    "DispatchService",
    "DispatchValidationError",
    "IssueReceipt",
    "PromotionDecision",
    "RerankMove",
    "ReplenishReport",
    "SEAT_CONFIRMED",
    "SEAT_PENDING",
    "SEAT_PROMOTED",
    "SEAT_WITHDRAWN",
    "SkippedWaitlistDecision",
    "WaitlistEntry",
    "WarningIngestReport",
    "WarningItemReport",
    "aspects_collide",
    "extract_dispatch_request_id",
    "normalize_seat_status",
]
