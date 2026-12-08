from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Sequence

from paraglider_ridge_rank.aspect_div_mixer import AspectDivMixerService, AspectMixConfig
from paraglider_ridge_rank.dispatch_orders import (
    DispatchOrderService,
    DispatchReplenishConfig,
)
from paraglider_ridge_rank.glider_rank_journal import GliderRankJournalService
from paraglider_ridge_rank.launch_safety_ranker import LaunchSafetyRankerService, SafetyRankerConfig
from paraglider_ridge_rank.pilot_ctx_prep import PilotContextService
from paraglider_ridge_rank.ridge_policy_vault import RidgePolicyVaultService
from paraglider_ridge_rank.ridge_wal_db import RidgeWalStore
from paraglider_ridge_rank.shear_win_rerank import ShearWinConfig, ShearWinRerankService
from paraglider_ridge_rank.thermal_rank_eval import ThermalRankEvalService
from paraglider_ridge_rank.thermal_welford_norm import ThermalWelfordNormService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_policy_path() -> Path:
    env_path = os.environ.get("PARAGLIDER_POLICY_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "ridge_policy.json"


def _default_sites_path() -> Path:
    env_path = os.environ.get("PARAGLIDER_SITES_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "launch_sites_seed.json"


class RidgeDispatchPipeline:
    """End-to-end orchestrator wiring all 8 paraglider ranking subsystems."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        sites_path: str | Path | None = None,
    ) -> None:
        resolved_db = db_path if db_path is not None else os.environ.get("PARAGLIDER_DB_PATH", ":memory:")
        self.store = RidgeWalStore(resolved_db)
        self.policy_path = Path(policy_path) if policy_path is not None else _default_policy_path()
        self.sites_path = Path(sites_path) if sites_path is not None else _default_sites_path()

        self.pilot_service = PilotContextService()
        self.welford_service = ThermalWelfordNormService()
        self.ranker_service = LaunchSafetyRankerService()
        self.aspect_mixer = AspectDivMixerService()
        self.shear_reranker = ShearWinRerankService()
        self.journal_service = GliderRankJournalService(self.store)
        self.policy_vault = RidgePolicyVaultService(
            store=self.store,
            ranker=self.ranker_service,
            shear_reranker=self.shear_reranker,
            journal=self.journal_service,
        )
        self.eval_service = ThermalRankEvalService()

        self.dispatch_service = DispatchOrderService(
            store=self.store,
            config=DispatchReplenishConfig(),
            envelope_checker=self._dispatch_envelope_check,
        )

        self._seed_sites_cache: dict[str, Any] = self._load_sites_seed()
        self._bootstrap_policy()

    def _dispatch_envelope_check(
        self,
        pilot_dict: dict[str, Any],
        site_dict: dict[str, Any],
    ) -> tuple[bool, tuple[str, ...]]:
        """Safety envelope predicate used by dispatch waitlist replenishment."""
        pilot_ctx = self.pilot_service.prepare(
            {
                "request_id": pilot_dict.get("request_id", "DISPATCH-PILOT"),
                "wing_rating": pilot_dict.get("wing_rating", "EN-B"),
                "orientation": pilot_dict.get("target_azimuth_deg", pilot_dict.get("aspect_bucket", "E")),
                "wind_speed": pilot_dict.get("preferred_wind_ms", pilot_dict.get("max_wind_ms", 5.5)),
                "launch_time_utc": pilot_dict.get("launch_time_utc", "2026-06-15T06:30:00Z"),
                "top_k": int(pilot_dict.get("top_k", 5) or 5),
            }
        )
        verdict = self.pilot_service.check_site_envelope(pilot_ctx, site_dict)
        return verdict.eligible, verdict.reason_codes

    def _load_sites_seed(self) -> dict[str, Any]:
        if self.sites_path.is_file():
            return json.loads(self.sites_path.read_text(encoding="utf-8"))
        return {"reference_time_utc": "2026-06-15T06:30:00Z", "sites": []}

    def _bootstrap_policy(self) -> None:
        if self.policy_path.is_file():
            rev = self.policy_vault.load_seed_file(self.policy_path)
        else:
            rev = self.policy_vault.bootstrap(
                {
                    "policy_id": "ridge-default-policy",
                    "version": 1,
                    "temperature": 1.25,
                    "ood_energy_threshold": -1.2,
                    "ood_zscore_cap": 6.5,
                    "max_consecutive_aspect": 1,
                    "sliding_window_size": 3,
                    "diversity_penalty": 0.35,
                    "thermal_half_life_min": 90.0,
                    "min_thermal_decay_factor": 0.2,
                    "category_weights": {
                        "ridge_soaring": 0.35,
                        "thermal_bowl": 0.30,
                        "coastal_cliff": 0.20,
                        "alpine_launch": 0.15,
                    },
                    "category_min_quotas": {
                        "ridge_soaring": 1,
                        "thermal_bowl": 1,
                        "coastal_cliff": 0,
                        "alpine_launch": 0,
                    },
                }
            )
        self._sync_non_cached_configs(rev.payload)

    def _sync_non_cached_configs(self, payload: dict[str, Any]) -> None:
        wing_limits = payload.get("wing_wind_limits_ms")
        if isinstance(wing_limits, dict):
            self.pilot_service.update_limits(wing_limits)
        mix_cfg = AspectMixConfig(
            max_consecutive_aspect=int(payload.get("max_consecutive_aspect", 1)),
            sliding_window_size=int(payload.get("sliding_window_size", 3)),
            diversity_penalty=float(payload.get("diversity_penalty", 0.35)),
            category_weights={k: float(v) for k, v in dict(payload.get("category_weights", {})).items()},
            category_min_quotas={k: int(v) for k, v in dict(payload.get("category_min_quotas", {})).items()},
        )
        self.aspect_mixer.update_config(mix_cfg)
        self.dispatch_service.update_config(
            DispatchReplenishConfig(
                thermal_half_life_min=float(payload.get("thermal_half_life_min", 90.0)),
                min_thermal_decay_factor=float(payload.get("min_thermal_decay_factor", 0.2)),
                max_consecutive_aspect=int(payload.get("max_consecutive_aspect", 1)),
                collision_angle_deg=float(payload.get("dispatch_collision_angle_deg", 22.5)),
            )
        )

    def default_sites(self) -> list[dict[str, Any]]:
        return [dict(s) for s in self._seed_sites_cache.get("sites", [])]

    def run_rerank(
        self,
        pilot_request: dict[str, Any],
        sites: Sequence[dict[str, Any]] | None = None,
        valid_mask: Sequence[int] | None = None,
        persist_journal: bool = True,
    ) -> dict[str, Any]:
        active_rev = self.policy_vault.get_active()
        self._sync_non_cached_configs(active_rev.payload)

        pilot_ctx = self.pilot_service.prepare(pilot_request)
        site_list = list(sites) if sites is not None else self.default_sites()
        if valid_mask is not None and len(valid_mask) != len(site_list):
            raise ValueError("valid_mask length must match sites length")

        suitability_map = {}
        for idx, site in enumerate(site_list):
            if valid_mask is not None and valid_mask[idx] == 0:
                continue
            sid = str(site.get("site_id", f"SITE-{idx}"))
            suitability_map[sid] = self.pilot_service.check_site_envelope(pilot_ctx, site)

        welford_report = self.welford_service.fit_transform(site_list, valid_mask=valid_mask)
        rank_result = self.ranker_service.score_batch(
            pilot=pilot_ctx,
            sites=site_list,
            norm_features=welford_report.site_features,
            suitability_map=suitability_map,
            valid_mask=valid_mask,
            config_hash=active_rev.config_hash,
        )
        mix_result = self.aspect_mixer.mix(rank_result.candidates, top_k=pilot_ctx.top_k)
        shear_result = self.shear_reranker.rerank(
            candidates=mix_result.selected,
            launch_time_utc=pilot_ctx.launch_time_utc,
            config_hash=active_rev.config_hash,
        )

        journal_dict: dict[str, Any] | None = None
        if persist_journal:
            entry = self.journal_service.record_rerank(
                request_id=pilot_ctx.request_id,
                config_hash=active_rev.config_hash,
                rerank_result=shear_result,
                extra_meta={
                    "wing_rating": pilot_ctx.wing_rating,
                    "policy_version": active_rev.version,
                    "max_consecutive_aspect_run": mix_result.max_consecutive_aspect_run,
                },
            )
            journal_dict = entry.to_dict()

        return {
            "request_id": pilot_ctx.request_id,
            "policy_version": active_rev.version,
            "config_hash": active_rev.config_hash,
            "db_status": self.store.status_snapshot(),
            "pilot_context": pilot_ctx.to_dict(),
            "welford_summary": {
                "valid_count": welford_report.valid_count,
                "reason_codes": list(welford_report.reason_codes),
            },
            "safety_ranking": rank_result.to_dict(),
            "aspect_mixing": mix_result.to_dict(),
            "final_dispatch": shear_result.to_dict(),
            "journal_entry": journal_dict,
        }

    # ------------------------------------------------------------------
    # Takeoff dispatch order interface (排单生命周期)
    # ------------------------------------------------------------------

    def _dispatch_site_lookup(self, sites: Sequence[dict[str, Any]] | None) -> dict[str, dict[str, Any]]:
        lookup: dict[str, dict[str, Any]] = {}
        for site in self.default_sites():
            sid = str(site.get("site_id", ""))
            if sid:
                lookup[sid] = site
        for site in sites or []:
            if isinstance(site, dict):
                sid = str(site.get("site_id", ""))
                if sid:
                    lookup[sid] = site
        return lookup

    @staticmethod
    def _seat_draft_from_slot(slot: dict[str, Any], site_lookup: dict[str, dict[str, Any]]) -> dict[str, Any]:
        site = site_lookup.get(str(slot.get("site_id", "")), {})
        return {
            "site_id": slot.get("site_id"),
            "site_name": slot.get("site_name") or site.get("site_name", ""),
            "ridge_zone": slot.get("ridge_zone") or site.get("ridge_zone", ""),
            "terrain_type": slot.get("terrain_type") or site.get("terrain_type", ""),
            "aspect_bucket": slot.get("aspect_bucket", ""),
            "launch_azimuth_deg": slot.get("launch_azimuth_deg", 0.0),
            "wind_dir_deg": site.get("wind_dir_deg"),
            "wind_speed_ms": site.get("wind_speed_ms", 0.0),
            "turbulence_idx": site.get("turbulence_idx", 0.0),
            "min_wing_rating": site.get("min_wing_rating", "EN-A"),
            "thermal_peak_utc": slot.get("thermal_peak_utc") or site.get("thermal_peak_utc", ""),
            "thermal_lift_ms": site.get("thermal_lift_ms", 0.0),
            "score": slot.get("final_score", slot.get("base_score", 0.0)),
        }

    @staticmethod
    def _waitlist_drafts_from_rerank(
        rerank: dict[str, Any],
        final_slot_dicts: Sequence[dict[str, Any]],
        site_lookup: dict[str, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        final_ids = {str(s.get("site_id")) for s in final_slot_dicts}
        drafts: list[dict[str, Any]] = []
        for cand in rerank.get("safety_ranking", {}).get("candidates", []):
            sid = str(cand.get("site_id", ""))
            if not sid or sid in final_ids or not cand.get("valid", True):
                continue
            site = site_lookup.get(sid, {})
            if cand.get("ood_rejected"):
                continue
            drafts.append(
                {
                    "site_id": sid,
                    "site_name": cand.get("site_name") or site.get("site_name", ""),
                    "ridge_zone": cand.get("ridge_zone") or site.get("ridge_zone", ""),
                    "terrain_type": cand.get("terrain_type") or site.get("terrain_type", ""),
                    "aspect_bucket": cand.get("aspect_bucket", ""),
                    "launch_azimuth_deg": cand.get("launch_azimuth_deg", 0.0),
                    "wind_dir_deg": site.get("wind_dir_deg"),
                    "wind_speed_ms": site.get("wind_speed_ms", 0.0),
                    "turbulence_idx": site.get("turbulence_idx", 0.0),
                    "min_wing_rating": site.get("min_wing_rating", "EN-A"),
                    "thermal_peak_utc": cand.get("thermal_peak_utc") or site.get("thermal_peak_utc", ""),
                    "thermal_lift_ms": cand.get("thermal_lift_ms", site.get("thermal_lift_ms", 0.0)),
                    "score": cand.get("raw_logit", 0.0),
                    "shear_warnings": site.get("shear_warnings", []),
                }
            )
        drafts.sort(key=lambda d: (-float(d.get("score", 0.0)), str(d.get("site_id"))))
        return drafts

    def issue_dispatch_order(self, body: dict[str, Any]) -> dict[str, Any]:
        """Issue a 排单; same request id replays the original order and state."""
        from paraglider_ridge_rank.dispatch_orders import extract_dispatch_request_id

        request_id = extract_dispatch_request_id(body)
        if request_id:
            existing = self.dispatch_service.find_by_request_id(request_id)
            if existing is not None:
                data = self.dispatch_service.serialize(existing)
                data["replayed"] = True
                data["created"] = False
                data["idempotent"] = True
                return data

        draft: dict[str, Any] = dict(body)
        explicit_seats = any(key in body for key in ("seats", "slots", "order_seats", "dispatch_seats", "lineup"))
        pilot_body = body.get("pilot")
        if isinstance(pilot_body, dict) and not explicit_seats:
            rerank = self.run_rerank(
                pilot_body,
                sites=body.get("sites"),
                valid_mask=body.get("valid_mask"),
                persist_journal=bool(body.get("persist_journal", True)),
            )
            site_lookup = self._dispatch_site_lookup(body.get("sites"))
            slot_dicts = rerank["final_dispatch"]["final_slots"]
            draft["seats"] = [self._seat_draft_from_slot(slot, site_lookup) for slot in slot_dicts]
            if not body.get("waitlist") and not body.get("waitlist_entries"):
                draft["waitlist"] = self._waitlist_drafts_from_rerank(rerank, slot_dicts, site_lookup)
            draft.setdefault("launch_time_utc", rerank["pilot_context"]["launch_time_utc"])
            draft.setdefault("pilot", rerank["pilot_context"])
            draft.setdefault("config_hash", rerank["config_hash"])

        receipt = self.dispatch_service.issue_order(draft)
        data = self.dispatch_service.serialize(receipt.order)
        data["replayed"] = receipt.replayed
        data["created"] = receipt.created
        data["idempotent"] = True
        return data

    def get_dispatch_order(
        self,
        order_id: str | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        return self.dispatch_service.serialize(
            self.dispatch_service.get_order(order_id=order_id, request_id=request_id)
        )

    def list_dispatch_orders(self) -> list[dict[str, Any]]:
        return [self.dispatch_service.serialize(order) for order in self.dispatch_service.list_orders()]

    def ingest_dispatch_warnings(self, body: dict[str, Any]) -> dict[str, Any]:
        report = self.dispatch_service.ingest_warnings(body)
        data = report.to_dict()
        data["orders"] = [self.dispatch_service.serialize(order) for order in report.orders]
        return data

    def replenish_dispatch_order(
        self,
        body: dict[str, Any],
        path_params: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        params = path_params or {}
        order_id = body.get("order_id") or params.get("order_id")
        request_id = body.get("request_id") or body.get("dispatch_request_id") or params.get("request_id")
        max_promotions = body.get("max_promotions")
        if max_promotions is not None and not isinstance(max_promotions, bool):
            max_promotions = int(max_promotions)
        report = self.dispatch_service.replenish(
            order_id=str(order_id) if order_id else None,
            request_id=str(request_id) if request_id else None,
            max_promotions=max_promotions,
            actor=str(body.get("actor", "dispatcher")),
            note=str(body.get("note", "")),
        )
        data = report.to_dict()
        data["order"] = self.dispatch_service.serialize(report.order)
        return data

    def confirm_dispatch_seats(
        self,
        body: dict[str, Any],
        path_params: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        params = path_params or {}
        order_id = body.get("order_id") or params.get("order_id")
        request_id = body.get("request_id") or body.get("dispatch_request_id") or params.get("request_id")
        seat_ids = body.get("seat_ids") or body.get("seat_refs") or body.get("seats_to_confirm")
        if seat_ids is not None and not isinstance(seat_ids, list):
            seat_ids = [seat_ids]
        order = self.dispatch_service.confirm_seats(
            order_id=str(order_id) if order_id else None,
            request_id=str(request_id) if request_id else None,
            seat_ids=[str(x) for x in seat_ids] if seat_ids else None,
            confirm_all_pending=bool(body.get("confirm_all_pending", body.get("confirm_all", False))),
            actor=str(body.get("actor", "dispatcher")),
        )
        return self.dispatch_service.serialize(order)

    # Alternative facade names for the same takeoff dispatch interface.
    create_dispatch_order = issue_dispatch_order
    submit_dispatch_order = issue_dispatch_order
    dispatch_issue = issue_dispatch_order
    apply_dispatch_warnings = ingest_dispatch_warnings
    ingest_dispatch_warning = ingest_dispatch_warnings
    backfill_dispatch = replenish_dispatch_order
    fill_dispatch_seats = replenish_dispatch_order

    @property
    def dispatch(self) -> DispatchOrderService:
        """Short alias for the dispatch order subsystem service."""
        return self.dispatch_service

    def publish_policy(
        self,
        expected_version: int,
        updates: dict[str, Any],
        actor: str = "dispatcher",
        note: str = "policy update",
    ) -> dict[str, Any]:
        receipt = self.policy_vault.publish(
            expected_version=expected_version,
            updates=updates,
            actor=actor,
            note=note,
        )
        self._sync_non_cached_configs(receipt.revision.payload)
        return receipt.to_dict()

    def rollback_policy(
        self,
        expected_version: int,
        target_version: int,
        actor: str = "dispatcher",
        note: str = "",
    ) -> dict[str, Any]:
        receipt = self.policy_vault.rollback(
            expected_version=expected_version,
            target_version=target_version,
            actor=actor,
            note=note,
        )
        self._sync_non_cached_configs(receipt.revision.payload)
        return receipt.to_dict()

    def evaluate_benchmarks(self, queries: Sequence[dict[str, Any]] | None = None) -> dict[str, Any]:
        if queries is None:
            sample_eval = _project_root() / "sample_data" / "ridge_eval_cases.json"
            if sample_eval.is_file():
                queries = json.loads(sample_eval.read_text(encoding="utf-8"))
            else:
                queries = []
        summary = self.eval_service.evaluate_batch(queries)
        return summary.to_dict()

    def close(self) -> None:
        self.store.close()
