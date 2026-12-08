"""Tests for the takeoff dispatch order interface.

Covers the five invariants from the task:
1. Issued 排单 + late gust warning covering takeoff -> site withdrawn from the
   current lineup immediately, original order still queryable.
2. Thermal-window replenishment fills vacancies without reshuffling confirmed
   safety seats; the system decides aspect-collision placement and which pending
   seats may be reranked.
3. Same-warning corrections arriving concurrently / out of order are arbitrated
   by monotonic revision; old bulletins never restore a withdrawn site.
4. Retries of the same dispatch request recognize the original order and its
   current state and never add a dispatch record.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from paraglider_ridge_rank.dispatch_orders import (
    REASON_ASPECT_COLLISION_CONFIRMED,
    REASON_DUPLICATE_WARNING_REVISION,
    REASON_GUST_COVERS_LAUNCH,
    REASON_PROMOTED_SEPARATED,
    REASON_STALE_WARNING_REVISION,
    REASON_WAITLIST_THERMAL_EXPIRED,
    EVENT_SITE_WITHDRAWN,
    EVENT_WARNING_STALE_SUPPRESSED,
    DispatchOrderService,
    DispatchReplenishConfig,
)
from paraglider_ridge_rank.pipeline import RidgeDispatchPipeline
from paraglider_ridge_rank.ridge_wal_db import RidgeWalStore
from paraglider_ridge_rank.server import create_http_server

LAUNCH = "2026-06-15T06:30:00Z"


def _seat(site_id: str, aspect: str, *, status: str = "pending", az: float | None = None,
          wind_dir: float | None = None, score: float = 3.0, lift: float = 2.6,
          peak: str = "2026-06-15T06:20:00Z", wind_speed: float = 5.2) -> dict:
    return {
        "site_id": site_id,
        "site_name": site_id,
        "aspect_bucket": aspect,
        "launch_azimuth_deg": az if az is not None else float({"E": 90, "S": 180, "W": 270, "N": 0}.get(aspect, 0)),
        "wind_dir_deg": wind_dir if wind_dir is not None else float({"E": 90, "S": 180, "W": 270, "N": 0}.get(aspect, 0)),
        "wind_speed_ms": wind_speed,
        "terrain_type": "ridge_soaring",
        "thermal_peak_utc": peak,
        "thermal_lift_ms": lift,
        "score": score,
        "status": status,
    }


def _wait(site_id: str, aspect: str, *, score: float = 3.0, lift: float = 3.0,
          peak: str = "2026-06-15T06:28:00Z", wind_dir: float | None = None) -> dict:
    return _seat(site_id, aspect, status="waiting", score=score, lift=lift, peak=peak, wind_dir=wind_dir)


def _three_seat_body(request_id: str = "DISP-TEST-1") -> dict:
    return {
        "request_id": request_id,
        "actor": "dispatcher-test",
        "launch_time_utc": LAUNCH,
        "target_seats": 3,
        "pilot": {
            "request_id": "PILOT-TEST",
            "wing_rating": "EN-B",
            "target_azimuth_deg": 90.0,
            "preferred_wind_ms": 5.5,
            "launch_time_utc": LAUNCH,
            "top_k": 5,
        },
        "seats": [
            _seat("SITE-CONF-E", "E", status="confirmed", az=88.0, wind_dir=90.0, score=4.0, lift=3.0, peak="2026-06-15T06:00:00Z"),
            _seat("SITE-PEND-S", "S", az=178.0, wind_dir=180.0, score=3.2, lift=2.6, peak="2026-06-15T06:20:00Z"),
            _seat("SITE-PEND-W", "W", az=270.0, wind_dir=272.0, score=2.8, lift=2.2, peak="2026-06-15T06:10:00Z"),
        ],
        "waitlist": [
            _wait("WL-COLLIDE-E", "E", score=3.9, lift=3.6, peak="2026-06-15T06:25:00Z", wind_dir=95.0),
            _wait("WL-CLEAN-N", "N", score=3.0, lift=3.1, peak="2026-06-15T06:28:00Z", wind_dir=358.0),
            _wait("WL-EXPIRED", "NW", score=4.5, lift=4.0, peak="2026-06-15T02:00:00Z", wind_dir=310.0),
        ],
    }


def _warning(warning_id: str, revision: int, site_id: str, *,
             start: str = "2026-06-15T06:15:00Z", end: str = "2026-06-15T06:45:00Z") -> dict:
    return {
        "warning_id": warning_id,
        "revision": revision,
        "site_id": site_id,
        "start_utc": start,
        "end_utc": end,
        "severity": "gust",
        "actor": "meteo-bridge",
    }


class TestDispatchOrderLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = RidgeDispatchPipeline(db_path=":memory:")

    def tearDown(self) -> None:
        self.pipe.close()

    def test_issue_creates_order_and_retry_is_idempotent(self) -> None:
        body = _three_seat_body("DISP-IDEM-1")
        first = self.pipe.issue_dispatch_order(body)
        self.assertFalse(first["replayed"])
        self.assertTrue(first["created"])
        self.assertEqual([s["site_id"] for s in first["seats"]],
                         ["SITE-CONF-E", "SITE-PEND-S", "SITE-PEND-W"])
        self.assertEqual(len(self.pipe.dispatch_service.list_orders()), 1)

        # Same dispatch request retry (even with a different payload body)
        # must recognize the original order and not add a dispatch record.
        retry = self.pipe.issue_dispatch_order({**body, "seats": [_seat("DIFFERENT", "N")]})
        self.assertTrue(retry["replayed"])
        self.assertEqual(retry["order_id"], first["order_id"])
        self.assertEqual(len(self.pipe.dispatch_service.list_orders()), 1)
        self.assertEqual([s["site_id"] for s in retry["seats"]],
                         ["SITE-CONF-E", "SITE-PEND-S", "SITE-PEND-W"])

    def test_late_gust_warning_withdraws_site_but_original_remains_queryable(self) -> None:
        self.pipe.issue_dispatch_order(_three_seat_body("DISP-WD-1"))
        report = self.pipe.ingest_dispatch_warnings(_warning("GUST-S", 1, "SITE-PEND-S"))
        item = report["reports"][0]
        self.assertTrue(item["applied"])
        self.assertEqual(item["reason_code"], REASON_GUST_COVERS_LAUNCH)
        self.assertEqual(item["withdrawn_site_ids"], ["SITE-PEND-S"])

        order = self.pipe.get_dispatch_order(request_id="DISP-WD-1")
        current_ids = [s["site_id"] for s in order["seats"]]
        original_ids = [s["site_id"] for s in order["original_seats"]]
        withdrawn_ids = [s["site_id"] for s in order["withdrawn_seats"]]
        self.assertNotIn("SITE-PEND-S", current_ids)  # 立即撤下当前单
        self.assertIn("SITE-PEND-S", original_ids)   # 原单仍可查
        self.assertIn("SITE-PEND-S", withdrawn_ids)
        self.assertEqual(order["status"], "alerted")
        self.assertIn(EVENT_SITE_WITHDRAWN, [e["event_type"] for e in order["events"]])
        withdraw_event = next(e for e in order["events"] if e["event_type"] == EVENT_SITE_WITHDRAWN)
        self.assertEqual(withdraw_event["payload"]["warning_id"], "GUST-S")

        # Retry after the alert returns the current (withdrawn) state.
        retry = self.pipe.issue_dispatch_order(_three_seat_body("DISP-WD-1"))
        self.assertTrue(retry["replayed"])
        self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in retry["seats"]])
        self.assertEqual(len(self.pipe.dispatch_service.list_orders()), 1)

    def test_half_open_window_boundary_uses_start_inclusive_end_exclusive(self) -> None:
        self.pipe.issue_dispatch_order(_three_seat_body("DISP-BND-1"))
        # Launch exactly at window end 06:30 -> [start, end) does NOT cover.
        end_boundary = self.pipe.ingest_dispatch_warnings(
            _warning("GUST-END", 1, "SITE-PEND-S",
                     start="2026-06-15T06:15:00Z", end=LAUNCH)
        )["reports"][0]
        self.assertFalse(end_boundary["covers_launch"])
        self.assertEqual(end_boundary["withdrawn_site_ids"], [])
        order = self.pipe.get_dispatch_order(request_id="DISP-BND-1")
        self.assertIn("SITE-PEND-S", [s["site_id"] for s in order["seats"]])

        # Launch exactly at window start -> covered.
        start_boundary = self.pipe.ingest_dispatch_warnings(
            _warning("GUST-START", 1, "SITE-PEND-W",
                     start=LAUNCH, end="2026-06-15T07:00:00Z")
        )["reports"][0]
        self.assertEqual(start_boundary["withdrawn_site_ids"], ["SITE-PEND-W"])


class TestWarningRevisionArbitration(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = RidgeDispatchPipeline(db_path=":memory:")
        self.pipe.issue_dispatch_order(_three_seat_body("DISP-WARN-1"))

    def tearDown(self) -> None:
        self.pipe.close()

    def test_stale_and_duplicate_bulletins_are_suppressed_and_cannot_restore(self) -> None:
        # Revision 1 (original covering bulletin) withdraws the S site.
        first = self.pipe.ingest_dispatch_warnings(_warning("GUST-X", 1, "SITE-PEND-S"))
        self.assertEqual(first["reports"][0]["withdrawn_site_ids"], ["SITE-PEND-S"])

        # Newer correction rev2 narrows the window away from launch (an
        # all-clear-ish correction).  The withdrawal stays sticky.
        correction = _warning("GUST-X", 2, "SITE-PEND-S",
                              start="2026-06-15T05:00:00Z", end="2026-06-15T06:00:00Z")
        rev2 = self.pipe.ingest_dispatch_warnings(correction)["reports"][0]
        self.assertTrue(rev2["applied"])
        self.assertFalse(rev2["covers_launch"])
        order = self.pipe.get_dispatch_order(request_id="DISP-WARN-1")
        self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in order["seats"]])

        # Old bulletin rev1 arrives late/out of order, even carrying a
        # cancelled/empty payload that a naive implementation would use to
        # restore the site.  It must be suppressed by the revision cursor.
        old_clear = dict(_warning("GUST-X", 1, "SITE-PEND-S"))
        old_clear["cancelled"] = True
        old_clear["intervals"] = []
        stale = self.pipe.ingest_dispatch_warnings(old_clear)["reports"][0]
        self.assertFalse(stale["applied"])
        self.assertEqual(stale["reason_code"], REASON_STALE_WARNING_REVISION)

        # Duplicate delivery of the newest revision is also idempotent.
        dup = self.pipe.ingest_dispatch_warnings(dict(correction))["reports"][0]
        self.assertEqual(dup["reason_code"], REASON_DUPLICATE_WARNING_REVISION)

        order = self.pipe.get_dispatch_order(request_id="DISP-WARN-1")
        self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in order["seats"]])
        event_types = [e["event_type"] for e in order["events"]]
        self.assertIn(EVENT_WARNING_STALE_SUPPRESSED, event_types)
        # Exactly one withdrawal event for the site.
        withdrawals = [e for e in order["events"]
                       if e["event_type"] == EVENT_SITE_WITHDRAWN
                       and e["payload"]["site_id"] == "SITE-PEND-S"]
        self.assertEqual(len(withdrawals), 1)

    def test_concurrent_out_of_order_revisions_produce_single_withdrawal(self) -> None:
        pipe = RidgeDispatchPipeline(db_path=":memory:")
        try:
            pipe.issue_dispatch_order(_three_seat_body("DISP-CONC-1"))
            errors: list[BaseException] = []

            def fire(revision: int) -> None:
                try:
                    pipe.ingest_dispatch_warnings(_warning("GUST-CONC", revision, "SITE-PEND-S"))
                except BaseException as exc:  # pragma: no cover - asserted below
                    errors.append(exc)

            revisions = [5, 1, 4, 2, 3, 1, 4]
            threads = [threading.Thread(target=fire, args=(r,)) for r in revisions]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=10)
            self.assertEqual(errors, [])

            order = pipe.get_dispatch_order(request_id="DISP-CONC-1")
            self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in order["seats"]])
            withdrawals = [e for e in order["events"]
                           if e["event_type"] == EVENT_SITE_WITHDRAWN
                           and e["payload"]["site_id"] == "SITE-PEND-S"]
            self.assertEqual(len(withdrawals), 1)
        finally:
            pipe.close()

    def test_shuffled_batch_is_arbitrated_by_revision(self) -> None:
        body = _three_seat_body("DISP-BATCH-1")
        self.pipe.issue_dispatch_order(body)
        batch = {
            "warnings": [
                _warning("GUST-B", 2, "SITE-PEND-S",
                         start="2026-06-15T06:15:00Z", end="2026-06-15T06:45:00Z"),
                _warning("GUST-B", 1, "SITE-PEND-S",
                         start="2026-06-15T06:15:00Z", end="2026-06-15T06:45:00Z"),
                _warning("GUST-B", 3, "SITE-PEND-S",
                         start="2026-06-15T06:15:00Z", end="2026-06-15T06:45:00Z"),
            ]
        }
        report = self.pipe.ingest_dispatch_warnings(batch)
        # Every revision applies in sequence within the serialized transaction;
        # the site is withdrawn exactly once and stays out.
        order = self.pipe.get_dispatch_order(request_id="DISP-BATCH-1")
        self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in order["seats"]])
        withdrawals = [e for e in order["events"] if e["event_type"] == EVENT_SITE_WITHDRAWN]
        self.assertEqual(len(withdrawals), 1)
        self.assertEqual(report["received"], 3)


class TestThermalReplenishment(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = RidgeDispatchPipeline(db_path=":memory:")

    def tearDown(self) -> None:
        self.pipe.close()

    def _withdraw_s(self, request_id: str = "DISP-REPL-1") -> None:
        self.pipe.issue_dispatch_order(_three_seat_body(request_id))
        self.pipe.ingest_dispatch_warnings(_warning("GUST-R", 1, "SITE-PEND-S"))

    def test_replenish_separates_collision_by_reranking_pending(self) -> None:
        self._withdraw_s()
        report = self.pipe.replenish_dispatch_order({"request_id": "DISP-REPL-1"})

        self.assertEqual(report["locked_confirmed_ids"], ["SITE-CONF-E"])
        self.assertEqual(report["promoted_ids"], ["WL-COLLIDE-E"])
        # The pending W seat is moved from slot 3 to slot 2 to separate the
        # promoted E candidate from the locked confirmed E seat.
        self.assertEqual(report["reranked_ids"], ["SITE-PEND-W"])
        move = report["reranked_seats"][0]
        self.assertEqual((move["site_id"], move["from_slot"], move["to_slot"]),
                         ("SITE-PEND-W", 3, 2))
        promo = report["promoted"][0]
        self.assertEqual(promo["resolution"], REASON_PROMOTED_SEPARATED)
        self.assertIn("SITE-CONF-E", promo["collision_with_confirmed"])

        final = report["order"]["seats"]
        self.assertEqual([s["site_id"] for s in final],
                         ["SITE-CONF-E", "SITE-PEND-W", "WL-COLLIDE-E"])
        self.assertEqual([s["aspect_bucket"] for s in final], ["E", "W", "E"])
        # Confirmed seat is untouched: same site, status and grid slot.
        conf = next(s for s in final if s["site_id"] == "SITE-CONF-E")
        self.assertEqual(conf["status"], "confirmed")
        self.assertEqual(conf["slot"], 1)
        self.assertEqual(conf["position"], 1)
        # Thermal-expired waitlist candidate is rejected with a reason.
        skipped = {s["site_id"]: s["reason_code"] for s in report["skipped_waitlist"]}
        self.assertEqual(skipped["WL-EXPIRED"], REASON_WAITLIST_THERMAL_EXPIRED)
        # Target seat count restored; withdrawn site never returns.
        self.assertEqual(report["active_count"], 3)
        self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in final])

        # A second replenish has no vacancies and promotes nothing new.
        again = self.pipe.replenish_dispatch_order({"request_id": "DISP-REPL-1"})
        self.assertEqual(again["filled_count"], 0)
        self.assertEqual(again["promoted_ids"], [])

    def test_unavoidable_confirmed_collision_swaps_in_clean_waitlist(self) -> None:
        body = {
            "request_id": "DISP-SWAP-1",
            "launch_time_utc": LAUNCH,
            "target_seats": 2,
            "pilot": {"wing_rating": "EN-A", "target_azimuth_deg": 90.0,
                      "preferred_wind_ms": 5.0, "launch_time_utc": LAUNCH},
            "seats": [
                _seat("C-E", "E", status="confirmed", az=90.0, wind_dir=90.0, score=4.0),
                _seat("P-S", "S", az=180.0, wind_dir=180.0, score=3.0),
            ],
            "waitlist": [
                _wait("W-E-COLLIDE", "E", score=4.2, lift=4.0, peak="2026-06-15T06:29:00Z", wind_dir=91.0),
                _wait("W-N-CLEAN", "N", score=2.0, lift=2.0, peak="2026-06-15T06:29:00Z", wind_dir=1.0),
            ],
        }
        self.pipe.issue_dispatch_order(body)
        self.pipe.ingest_dispatch_warnings(_warning("GUST-SW", 1, "P-S"))
        report = self.pipe.replenish_dispatch_order({"request_id": "DISP-SWAP-1"})

        # Only the single adjacent flex slot exists next to the locked E seat:
        # the high-score colliding candidate is swapped for the clean one.
        self.assertEqual(report["promoted_ids"], ["W-N-CLEAN"])
        deferred = {s["site_id"]: s["reason_code"] for s in report["deferred_waitlist"]}
        self.assertEqual(deferred["W-E-COLLIDE"], REASON_ASPECT_COLLISION_CONFIRMED)
        final = report["order"]["seats"]
        self.assertEqual([s["site_id"] for s in final], ["C-E", "W-N-CLEAN"])
        self.assertEqual([s["aspect_bucket"] for s in final], ["E", "N"])
        conf = next(s for s in final if s["site_id"] == "C-E")
        self.assertEqual(conf["status"], "confirmed")
        self.assertEqual(conf["slot"], 1)

    def test_withdrawn_site_is_never_repromoted_from_waitlist(self) -> None:
        body = _three_seat_body("DISP-LOCK-1")
        body["waitlist"].append(_wait("SITE-PEND-S", "S", score=5.0, lift=5.0,
                                      peak="2026-06-15T06:29:00Z", wind_dir=180.0))
        self.pipe.issue_dispatch_order(body)
        self.pipe.ingest_dispatch_warnings(_warning("GUST-LOCK", 1, "SITE-PEND-S"))
        report = self.pipe.replenish_dispatch_order({"request_id": "DISP-LOCK-1"})
        promoted = set(report["promoted_ids"])
        self.assertNotIn("SITE-PEND-S", promoted)
        locked = {s["site_id"]: s["reason_code"] for s in report["skipped_waitlist"]}
        self.assertEqual(locked["SITE-PEND-S"], "WITHDRAWN_SITE_LOCKED")

    def test_max_promotions_caps_fill(self) -> None:
        self._withdraw_s("DISP-CAP-1")
        report = self.pipe.replenish_dispatch_order(
            {"request_id": "DISP-CAP-1", "max_promotions": 0}
        )
        self.assertEqual(report["filled_count"], 0)
        self.assertEqual(report["unfilled_slots"], 1)


class TestDispatchPersistenceAndPipeline(unittest.TestCase):
    def test_file_db_reopens_and_retry_recognizes_current_state(self) -> None:
        with tempfile.TemporaryDirectory(prefix="dispatch_db_") as tmp:
            db_path = Path(tmp) / "dispatch.sqlite"
            pipe1 = RidgeDispatchPipeline(db_path=db_path)
            try:
                body = _three_seat_body("DISP-FILE-1")
                pipe1.issue_dispatch_order(body)
                pipe1.ingest_dispatch_warnings(_warning("GUST-F", 1, "SITE-PEND-S"))
            finally:
                pipe1.close()

            pipe2 = RidgeDispatchPipeline(db_path=db_path)
            try:
                # Retry against a fresh pipeline/process-equivalent instance.
                retry = pipe2.issue_dispatch_order(_three_seat_body("DISP-FILE-1"))
                self.assertTrue(retry["replayed"])
                self.assertNotIn("SITE-PEND-S", [s["site_id"] for s in retry["seats"]])
                self.assertEqual(len(pipe2.dispatch_service.list_orders()), 1)
                order = pipe2.get_dispatch_order(request_id="DISP-FILE-1")
                self.assertIn("SITE-PEND-S", [s["site_id"] for s in order["original_seats"]])
                self.assertTrue(
                    any(e["event_type"] == EVENT_SITE_WITHDRAWN for e in order["events"])
                )
                # Replenish works after reopen.
                report = pipe2.replenish_dispatch_order({"request_id": "DISP-FILE-1"})
                self.assertGreaterEqual(report["filled_count"], 1)
            finally:
                pipe2.close()

    def test_pipeline_derived_issue_from_ranking_bundle(self) -> None:
        pipe = RidgeDispatchPipeline(db_path=":memory:")
        try:
            data = pipe.issue_dispatch_order(
                {
                    "request_id": "DISP-PIPELINE-1",
                    "confirmed_count": 1,
                    "pilot": {
                        "request_id": "PILOT-P",
                        "wing_rating": "EN-B",
                        "orientation": "E",
                        "wind_speed": 5.5,
                        "launch_time_utc": LAUNCH,
                        "top_k": 4,
                    },
                }
            )
            self.assertFalse(data["replayed"])
            self.assertGreaterEqual(len(data["seats"]), 1)
            self.assertGreaterEqual(len(data["waitlist"]), 1)
            self.assertTrue(any(s["confirmed"] for s in data["seats"]))
            # Every issued seat has the canonical dispatch fields.
            for seat in data["seats"]:
                self.assertIn(seat["aspect_bucket"], {"N", "NE", "E", "SE", "S", "SW", "W", "NW"})
            retry = pipe.issue_dispatch_order(
                {
                    "request_id": "DISP-PIPELINE-1",
                    "pilot": {
                        "wing_rating": "EN-B", "orientation": "E", "wind_speed": 5.5,
                        "launch_time_utc": LAUNCH, "top_k": 4,
                    },
                }
            )
            self.assertTrue(retry["replayed"])
            self.assertEqual(len(pipe.dispatch_service.list_orders()), 1)
        finally:
            pipe.close()

    def test_service_accepts_injected_store_and_config(self) -> None:
        store = RidgeWalStore(":memory:")
        try:
            service = DispatchOrderService(store, config=DispatchReplenishConfig(max_consecutive_aspect=1))
            receipt = service.issue_order(_three_seat_body("DISP-RAW-1"))
            self.assertFalse(receipt.replayed)
            again = service.issue_order(_three_seat_body("DISP-RAW-1"))
            self.assertTrue(again.replayed)
        finally:
            store.close()


class TestDispatchHttpInterface(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dispatch_http_test_")
        self.httpd = create_http_server(
            host="127.0.0.1", port=0, db_path=str(Path(self._tmp.name) / "http.sqlite")
        )
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.httpd.shutdown()
        self.httpd.pipeline.close()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        self._tmp.cleanup()

    def _call(self, method: str, path: str, payload: dict | None = None, expect: int = 200) -> dict:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = Request(
            self.base + path,
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        try:
            with urlopen(req, timeout=5) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(resp.status, expect, body)
                return body
        except HTTPError as exc:
            body = json.loads(exc.read().decode("utf-8"))
            self.assertEqual(exc.code, expect, body)
            return body

    def test_http_dispatch_full_flow_and_routes(self) -> None:
        routes = self._call("GET", "/routes")
        paths = {r["path"] for r in routes["data"]["routes"]}
        self.assertIn("/api/dispatch/orders", paths)
        self.assertIn("/api/dispatch/warnings", paths)
        self.assertIn("/api/dispatch/replenish", paths)

        body = {
            "request_id": "HTTP-DISP-1",
            "launch_time_utc": LAUNCH,
            "target_seats": 2,
            "seats": [
                _seat("HTTP-CONF-E", "E", status="confirmed", az=90.0, wind_dir=90.0, score=4.0),
                _seat("HTTP-PEND-S", "S", az=180.0, wind_dir=180.0, score=3.0),
            ],
            "waitlist": [
                _wait("HTTP-WL-E", "E", score=3.9, lift=3.4, peak="2026-06-15T06:28:00Z", wind_dir=92.0),
                _wait("HTTP-WL-N", "N", score=3.1, lift=3.0, peak="2026-06-15T06:29:00Z", wind_dir=0.0),
            ],
        }
        issued = self._call("POST", "/api/dispatch/orders", body)["data"]
        oid = issued["order_id"]
        self.assertFalse(issued["replayed"])

        retry = self._call("POST", "/api/dispatch/orders", body)["data"]
        self.assertTrue(retry["replayed"])
        self.assertEqual(retry["order_id"], oid)

        got = self._call("GET", f"/api/dispatch/orders/{oid}")["data"]["order"]
        self.assertEqual(len(got["original_seats"]), 2)
        got_q = self._call("GET", "/api/dispatch/orders?request_id=HTTP-DISP-1")["data"]["order"]
        self.assertEqual(got_q["order_id"], oid)

        warn = self._call("POST", "/api/dispatch/warnings", _warning("HTTP-GUST", 1, "HTTP-PEND-S"))
        self.assertEqual(warn["data"]["reports"][0]["withdrawn_site_ids"], ["HTTP-PEND-S"])

        stale = self._call(
            "POST", "/api/dispatch/warnings",
            _warning("HTTP-GUST", 0, "HTTP-PEND-S", start="2026-06-15T06:00:00Z", end="2026-06-15T06:10:00Z"),
        )
        self.assertEqual(stale["data"]["reports"][0]["reason_code"], REASON_STALE_WARNING_REVISION)

        replenished = self._call("POST", f"/api/dispatch/orders/{oid}/replenish", {})["data"]
        self.assertEqual(replenished["promoted_ids"], ["HTTP-WL-N"])
        final_ids = [s["site_id"] for s in replenished["order"]["seats"]]
        self.assertEqual(final_ids, ["HTTP-CONF-E", "HTTP-WL-N"])

        confirmed = self._call(
            "POST", f"/api/dispatch/orders/{oid}/confirm", {"seat_ids": ["HTTP-WL-N"]}
        )["data"]["order"]
        statuses = {s["site_id"]: s["status"] for s in confirmed["seats"]}
        self.assertEqual(statuses["HTTP-WL-N"], "confirmed")
        self.assertEqual(statuses["HTTP-CONF-E"], "confirmed")

        events = self._call("GET", f"/api/dispatch/orders/{oid}/events")["data"]["events"]
        self.assertTrue(any(e["event_type"] == EVENT_SITE_WITHDRAWN for e in events))

        missing = self._call("GET", "/api/dispatch/orders/DO-DOES-NOT-EXIST", expect=404)
        self.assertEqual(missing["code"], "DISPATCH_ORDER_NOT_FOUND")

        bad = self._call("POST", "/api/dispatch/orders", {"request_id": "BAD-1"}, expect=400)
        self.assertEqual(bad["code"], "DISPATCH_INVALID_REQUEST")

    def test_http_alias_routes_are_wired(self) -> None:
        body = _three_seat_body("HTTP-ALIAS-1")
        created = self._call("POST", "/api/dispatch/create", body)["data"]
        self.assertFalse(created["replayed"])
        oid = created["order_id"]
        self._call("POST", "/api/dispatch/withdraw", _warning("GUST-ALIAS", 1, "SITE-PEND-S"))
        filled = self._call("POST", "/api/dispatch/fill", {"order_id": oid})["data"]
        self.assertGreaterEqual(filled["filled_count"], 1)
        via_singular = self._call("GET", f"/api/dispatch/order/{oid}")["data"]["order"]
        self.assertEqual(via_singular["order_id"], oid)


if __name__ == "__main__":
    unittest.main()
