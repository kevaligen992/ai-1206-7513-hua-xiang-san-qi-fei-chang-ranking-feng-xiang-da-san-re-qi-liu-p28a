from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from typing import Any, Callable
from urllib.parse import parse_qsl, urlparse

from paraglider_ridge_rank.dispatch_orders import DispatchNotFoundError, DispatchOrderError
from paraglider_ridge_rank.pilot_ctx_prep import PilotInputError
from paraglider_ridge_rank.pipeline import RidgeDispatchPipeline
from paraglider_ridge_rank.ridge_wal_db import OptimisticLockError, PolicyNotFoundError

RouteHandler = Callable[[RidgeDispatchPipeline, dict[str, Any]], tuple[int, dict[str, Any]]]
PathRouteHandler = Callable[[RidgeDispatchPipeline, dict[str, Any], dict[str, str]], tuple[int, dict[str, Any]]]


def _ok_envelope(data: Any) -> dict[str, Any]:
    return {"status": "ok", "service": "paraglider_ridge_rank", "data": data}


def _err_envelope(code: str, message: str) -> dict[str, Any]:
    return {"status": "error", "service": "paraglider_ridge_rank", "code": code, "message": message}


def _require_fields(body: dict[str, Any], fields: tuple[str, ...]) -> None:
    missing = [f for f in fields if f not in body or body[f] is None]
    if missing:
        raise ValueError(f"missing required fields: {', '.join(missing)}")


def _handle_healthz(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    active = pipe.policy_vault.get_active()
    return HTTPStatus.OK, _ok_envelope(
        {
            "healthy": True,
            "policy_version": active.version,
            "config_hash": active.config_hash,
            "db": pipe.store.status_snapshot(),
        }
    )


def _pattern_display(pattern: re.Pattern[str]) -> str:
    """Render a path-param regex as a readable ``/api/.../{order_id}`` template."""
    text = pattern.pattern
    text = re.sub(r"\(\?P<(\w+)>\[\^/\]\+\)", r"{\1}", text)
    return text.strip("^$")


def _handle_routes(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    routes = [{"method": method, "path": path} for (method, path) in sorted(ROUTE_TABLE)]
    for methods, pattern, _handler in ROUTE_PATTERNS:
        for method in sorted(methods):
            routes.append({"method": method, "path": _pattern_display(pattern)})
    routes.sort(key=lambda item: (item["path"], item["method"]))
    return HTTPStatus.OK, _ok_envelope({"routes": routes})


def _handle_pilot_normalize(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("wing_rating", "orientation", "wind_speed", "launch_time_utc"))
    ctx = pipe.pilot_service.prepare(body)
    return HTTPStatus.OK, _ok_envelope(ctx.to_dict())


def _handle_welford_norm(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("sites",))
    sites = body["sites"]
    if not isinstance(sites, list):
        raise ValueError("sites must be a JSON array")
    mask = body.get("valid_mask")
    if mask is not None and not isinstance(mask, list):
        raise ValueError("valid_mask must be a JSON array")
    report = pipe.welford_service.fit_transform(sites, valid_mask=mask)
    return HTTPStatus.OK, _ok_envelope(report.to_dict())


def _handle_rank_score(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("pilot", "sites"))
    if not isinstance(body["pilot"], dict) or not isinstance(body["sites"], list):
        raise ValueError("pilot must be object and sites must be array")
    pilot_ctx = pipe.pilot_service.prepare(body["pilot"])
    sites = body["sites"]
    mask = body.get("valid_mask")
    welford = pipe.welford_service.fit_transform(sites, valid_mask=mask)
    suitability = {
        str(s.get("site_id", f"SITE-{i}")): pipe.pilot_service.check_site_envelope(pilot_ctx, s)
        for i, s in enumerate(sites)
        if mask is None or mask[i] != 0
    }
    active = pipe.policy_vault.get_active()
    res = pipe.ranker_service.score_batch(
        pilot=pilot_ctx,
        sites=sites,
        norm_features=welford.site_features,
        suitability_map=suitability,
        valid_mask=mask,
        config_hash=active.config_hash,
    )
    return HTTPStatus.OK, _ok_envelope(res.to_dict())


def _handle_aspect_mix(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("pilot", "sites"))
    rank_status, rank_env = _handle_rank_score(pipe, body)
    if rank_status != HTTPStatus.OK:
        return rank_status, rank_env
    pilot_ctx = pipe.pilot_service.prepare(body["pilot"])
    sites = body["sites"]
    mask = body.get("valid_mask")
    welford = pipe.welford_service.fit_transform(sites, valid_mask=mask)
    active = pipe.policy_vault.get_active()
    ranked = pipe.ranker_service.score_batch(
        pilot=pilot_ctx,
        sites=sites,
        norm_features=welford.site_features,
        valid_mask=mask,
        config_hash=active.config_hash,
    )
    mixed = pipe.aspect_mixer.mix(ranked.candidates, top_k=pilot_ctx.top_k)
    return HTTPStatus.OK, _ok_envelope(mixed.to_dict())


def _handle_shear_rerank(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("pilot", "sites"))
    pilot_ctx = pipe.pilot_service.prepare(body["pilot"])
    sites = body["sites"]
    mask = body.get("valid_mask")
    welford = pipe.welford_service.fit_transform(sites, valid_mask=mask)
    active = pipe.policy_vault.get_active()
    ranked = pipe.ranker_service.score_batch(
        pilot=pilot_ctx,
        sites=sites,
        norm_features=welford.site_features,
        valid_mask=mask,
        config_hash=active.config_hash,
    )
    mixed = pipe.aspect_mixer.mix(ranked.candidates, top_k=pilot_ctx.top_k)
    reranked = pipe.shear_reranker.rerank(
        candidates=mixed.selected,
        launch_time_utc=pilot_ctx.launch_time_utc,
        config_hash=active.config_hash,
    )
    return HTTPStatus.OK, _ok_envelope(reranked.to_dict())


def _handle_policy_current(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    return HTTPStatus.OK, _ok_envelope(pipe.policy_vault.get_active().to_dict())


def _handle_policy_history(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    return HTTPStatus.OK, _ok_envelope({"versions": pipe.policy_vault.list_history()})


def _handle_policy_publish(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("expected_version", "updates"))
    expected = body["expected_version"]
    if isinstance(expected, bool) or not isinstance(expected, int):
        raise ValueError("expected_version must be an integer")
    if not isinstance(body["updates"], dict):
        raise ValueError("updates must be a JSON object")
    receipt = pipe.publish_policy(
        expected_version=expected,
        updates=body["updates"],
        actor=str(body.get("actor", "http-operator")),
        note=str(body.get("note", "http policy publish")),
    )
    return HTTPStatus.OK, _ok_envelope(receipt)


def _handle_policy_rollback(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("expected_version", "target_version"))
    expected = body["expected_version"]
    target = body["target_version"]
    if isinstance(expected, bool) or not isinstance(expected, int):
        raise ValueError("expected_version must be an integer")
    if isinstance(target, bool) or not isinstance(target, int):
        raise ValueError("target_version must be an integer")
    receipt = pipe.rollback_policy(
        expected_version=expected,
        target_version=target,
        actor=str(body.get("actor", "http-operator")),
        note=str(body.get("note", "")),
    )
    return HTTPStatus.OK, _ok_envelope(receipt)


def _handle_journal_entries(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    entries = [e.to_dict() for e in pipe.journal_service.list_entries(limit=200)]
    return HTTPStatus.OK, _ok_envelope({"entries": entries, "summary": pipe.journal_service.get_cached_summary()})


def _handle_journal_verify(pipe: RidgeDispatchPipeline, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    res = pipe.journal_service.verify_persisted_chain()
    return HTTPStatus.OK, _ok_envelope(res.to_dict())


def _handle_journal_export(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("output_path",))
    res = pipe.journal_service.export_atomic_json(str(body["output_path"]))
    return HTTPStatus.OK, _ok_envelope(res.to_dict())


def _handle_eval_metrics(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    queries = body.get("queries")
    if queries is not None and not isinstance(queries, list):
        raise ValueError("queries must be a JSON array")
    return HTTPStatus.OK, _ok_envelope(pipe.evaluate_benchmarks(queries=queries))


def _handle_pipeline_rerank(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    _require_fields(body, ("pilot",))
    if not isinstance(body["pilot"], dict):
        raise ValueError("pilot must be a JSON object")
    sites = body.get("sites")
    if sites is not None and not isinstance(sites, list):
        raise ValueError("sites must be a JSON array")
    mask = body.get("valid_mask")
    if mask is not None and not isinstance(mask, list):
        raise ValueError("valid_mask must be a JSON array")
    persist = bool(body.get("persist_journal", True))
    res = pipe.run_rerank(body["pilot"], sites=sites, valid_mask=mask, persist_journal=persist)
    return HTTPStatus.OK, _ok_envelope(res)


# ---------------------------------------------------------------------------
# Takeoff dispatch order interface (排单 / 晚到阵风预警 / 热流补位)
# ---------------------------------------------------------------------------

def _handle_dispatch_order_issue(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    if not isinstance(body, dict):
        raise ValueError("dispatch request body must be a JSON object")
    data = pipe.issue_dispatch_order(body)
    return HTTPStatus.OK, _ok_envelope(data)


def _handle_dispatch_order_list(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    request_id = body.get("request_id") or body.get("dispatch_request_id")
    order_id = body.get("order_id")
    if request_id or order_id:
        order = pipe.get_dispatch_order(order_id=str(order_id) if order_id else None, request_id=str(request_id) if request_id else None)
        return HTTPStatus.OK, _ok_envelope({"orders": [order], "order": order})
    orders = pipe.list_dispatch_orders()
    return HTTPStatus.OK, _ok_envelope({"orders": orders, "count": len(orders)})


def _handle_dispatch_order_get(
    pipe: RidgeDispatchPipeline,
    _body: dict[str, Any],
    params: dict[str, str],
) -> tuple[int, dict[str, Any]]:
    if "request_id" in params:
        order = pipe.get_dispatch_order(request_id=params["request_id"])
    else:
        order = pipe.get_dispatch_order(order_id=params["order_id"])
    return HTTPStatus.OK, _ok_envelope({"order": order})


def _handle_dispatch_warnings(pipe: RidgeDispatchPipeline, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    if not isinstance(body, dict):
        raise ValueError("warning ingest body must be a JSON object")
    data = pipe.ingest_dispatch_warnings(body)
    return HTTPStatus.OK, _ok_envelope(data)


def _handle_dispatch_replenish(
    pipe: RidgeDispatchPipeline,
    body: dict[str, Any],
    params: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = pipe.replenish_dispatch_order(body, path_params=params or {})
    return HTTPStatus.OK, _ok_envelope(data)


def _handle_dispatch_confirm(
    pipe: RidgeDispatchPipeline,
    body: dict[str, Any],
    params: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = pipe.confirm_dispatch_seats(body, path_params=params or {})
    return HTTPStatus.OK, _ok_envelope({"order": data})


ROUTE_TABLE: dict[tuple[str, str], RouteHandler] = {
    ("GET", "/healthz"): _handle_healthz,
    ("GET", "/routes"): _handle_routes,
    ("GET", "/api/policy/current"): _handle_policy_current,
    ("GET", "/api/policy/history"): _handle_policy_history,
    ("GET", "/api/journal/entries"): _handle_journal_entries,
    ("POST", "/api/pilot/normalize"): _handle_pilot_normalize,
    ("POST", "/api/norm/welford"): _handle_welford_norm,
    ("POST", "/api/rank/score"): _handle_rank_score,
    ("POST", "/api/mix/aspect"): _handle_aspect_mix,
    ("POST", "/api/rerank/shear"): _handle_shear_rerank,
    ("POST", "/api/policy/publish"): _handle_policy_publish,
    ("POST", "/api/policy/rollback"): _handle_policy_rollback,
    ("POST", "/api/journal/verify"): _handle_journal_verify,
    ("POST", "/api/journal/export"): _handle_journal_export,
    ("POST", "/api/eval/metrics"): _handle_eval_metrics,
    ("POST", "/api/pipeline/rerank"): _handle_pipeline_rerank,
    # Takeoff dispatch order lifecycle.
    ("POST", "/api/dispatch/orders"): _handle_dispatch_order_issue,
    ("POST", "/api/dispatch/order"): _handle_dispatch_order_issue,
    ("GET", "/api/dispatch/order"): _handle_dispatch_order_list,
    ("POST", "/api/dispatch/create"): _handle_dispatch_order_issue,
    ("POST", "/api/dispatch/create-order"): _handle_dispatch_order_issue,
    ("POST", "/api/dispatch/issue"): _handle_dispatch_order_issue,
    ("POST", "/api/dispatch/retry"): _handle_dispatch_order_issue,
    ("GET", "/api/dispatch/orders"): _handle_dispatch_order_list,
    ("POST", "/api/dispatch/warnings"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/warning"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/alerts"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/withdraw"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/warning-ingest"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/ingest-warning"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/warning/ingest"): _handle_dispatch_warnings,
    ("POST", "/api/dispatch/replenish"): _handle_dispatch_replenish,
    ("POST", "/api/dispatch/backfill"): _handle_dispatch_replenish,
    ("POST", "/api/dispatch/fill"): _handle_dispatch_replenish,
    ("POST", "/api/dispatch/backfill-order"): _handle_dispatch_replenish,
    ("POST", "/api/dispatch/replenish-order"): _handle_dispatch_replenish,
    ("POST", "/api/dispatch/confirm"): _handle_dispatch_confirm,
}


# Path-parameter routes (matched after the exact table).  More specific
# patterns must precede the generic single-segment order pattern.
ROUTE_PATTERNS: list[tuple[set[str], re.Pattern[str], PathRouteHandler]] = [
    (
        {"GET"},
        re.compile(r"^/api/dispatch/orders/by-request/(?P<request_id>[^/]+)$"),
        _handle_dispatch_order_get,
    ),
    (
        {"GET"},
        re.compile(r"^/api/dispatch/order/(?P<order_id>[^/]+)$"),
        _handle_dispatch_order_get,
    ),
    (
        {"GET"},
        re.compile(r"^/api/dispatch/orders/(?P<order_id>[^/]+)/events$"),
        lambda pipe, _body, params: (
            HTTPStatus.OK,
            _ok_envelope(
                {"events": [e.to_dict() for e in pipe.dispatch_service.list_events(params["order_id"])]}
            ),
        ),
    ),
    (
        {"POST"},
        re.compile(r"^/api/dispatch/orders/(?P<order_id>[^/]+)/replenish$"),
        _handle_dispatch_replenish,
    ),
    (
        {"POST"},
        re.compile(r"^/api/dispatch/orders/(?P<order_id>[^/]+)/backfill$"),
        _handle_dispatch_replenish,
    ),
    (
        {"POST"},
        re.compile(r"^/api/dispatch/orders/(?P<order_id>[^/]+)/confirm$"),
        _handle_dispatch_confirm,
    ),
    (
        {"GET"},
        re.compile(r"^/api/dispatch/orders/(?P<order_id>[^/]+)$"),
        _handle_dispatch_order_get,
    ),
]


class RidgeRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler backed by RidgeDispatchPipeline."""

    server_version = "ParagliderRidgeRank/0.1"

    @property
    def pipeline(self) -> RidgeDispatchPipeline:
        return getattr(self.server, "pipeline")

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0")
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError(f"invalid Content-Length: {length_hdr!r}") from exc
        if length == 0:
            return {}
        if length < 0 or length > 4 * 1024 * 1024:
            raise ValueError("invalid payload size")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON request body must be an object")
        return data

    def _resolve_route(
        self, method: str, path: str
    ) -> tuple[RouteHandler | PathRouteHandler | None, dict[str, str]]:
        handler = ROUTE_TABLE.get((method, path))
        if handler is not None:
            return handler, {}
        for methods, pattern, pattern_handler in ROUTE_PATTERNS:
            if method not in methods:
                continue
            match = pattern.fullmatch(path)
            if match is not None:
                return pattern_handler, match.groupdict()
        return None, {}

    def _dispatch(self, method: str) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        handler, path_params = self._resolve_route(method, path)
        if handler is None:
            self._send_json(HTTPStatus.NOT_FOUND, _err_envelope("ROUTE_NOT_FOUND", f"no route for {method} {path}"))
            return
        try:
            if method == "POST":
                body = self._read_json_body()
            else:
                body = dict(parse_qsl(parsed.query, keep_blank_values=True))
            if path_params:
                status_code, payload = handler(self.pipeline, body, path_params)  # type: ignore[call-arg]
            else:
                status_code, payload = handler(self.pipeline, body)  # type: ignore[call-arg]
            self._send_json(status_code, payload)
        except DispatchNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, _err_envelope(exc.reason_code, str(exc)))
        except DispatchOrderError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, _err_envelope(exc.reason_code, str(exc)))
        except OptimisticLockError as exc:
            self._send_json(HTTPStatus.CONFLICT, _err_envelope(exc.reason_code, str(exc)))
        except PolicyNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, _err_envelope("POLICY_NOT_FOUND", str(exc)))
        except PilotInputError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, _err_envelope(exc.reason_code, str(exc)))
        except (ValueError, KeyError, TypeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, _err_envelope("INVALID_REQUEST", str(exc)))

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: str | None = None,
) -> ThreadingHTTPServer:
    pipeline = RidgeDispatchPipeline(db_path=db_path)
    httpd = ThreadingHTTPServer((host, port), RidgeRequestHandler)
    setattr(httpd, "pipeline", pipeline)
    return httpd


def main() -> int:
    parser = argparse.ArgumentParser(description="Paraglider Ridge Rank HTTP Server")
    parser.add_argument("--host", default=os.environ.get("PARAGLIDER_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("PARAGLIDER_PORT", "8000")))
    parser.add_argument("--db-path", default=os.environ.get("PARAGLIDER_DB_PATH"))
    args = parser.parse_args()

    httpd = create_http_server(host=args.host, port=args.port, db_path=args.db_path)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        pipeline = getattr(httpd, "pipeline", None)
        if pipeline is not None:
            pipeline.close()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
