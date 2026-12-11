"""Pure-stdlib HTTP API router and ThreadingHTTPServer for magnesium refining alignment."""

from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .coordinator import SmeltingCoordinator
from .smelt_epoch_db import EpochNotFoundError, VersionConflictError

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "description": "Service liveness and active epoch"},
    {"method": "GET", "path": "/routes", "description": "List all registered HTTP routes"},
    {"method": "POST", "path": "/api/v1/smelting/taps", "description": "Submit refining tap batch with grade-isolated receipt and optional trial"},
    {"method": "POST", "path": "/api/v1/smelting/trial", "description": "Pure rule-snapshot trial calculation without mutating production state"},
    {"method": "POST", "path": "/api/v1/smelting/grade-parity", "description": "Verify mixed-grade interleaved batches equal per-grade separate full batches"},
    {"method": "POST", "path": "/api/v1/smelting/receipt-decision", "description": "Evaluate shift-aware receipt issuance policy and decision basis"},
    {"method": "GET", "path": "/api/v1/smelting/state", "description": "Query active epoch and flux state"},
    {"method": "GET", "path": "/api/v1/smelting/audit", "description": "Query epoch, commit, and snapshot audit"},
    {"method": "POST", "path": "/api/v1/smelting/rollback", "description": "Rollback refining epoch rule"},
)


class SmeltingRouter:
    """Testable in-process HTTP request dispatcher decoupled from sockets."""

    def __init__(self, coordinator: SmeltingCoordinator) -> None:
        self.coordinator = coordinator

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        """Route an HTTP request and return (status_code, json_payload)."""
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        try:
            if upper_method == "GET" and path == "/healthz":
                rule = self.coordinator.db.get_active_rule()
                return (
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "magnesium_flux_accum",
                        "active_epoch": rule.epoch_version,
                    },
                )

            if upper_method == "GET" and path == "/routes":
                return (HTTPStatus.OK, {"routes": list(REGISTERED_ROUTES)})

            if upper_method == "GET" and path == "/api/v1/smelting/state":
                return (HTTPStatus.OK, self.coordinator.get_state())

            if upper_method == "GET" and path == "/api/v1/smelting/audit":
                limit_vals = query.get("limit", ["50"])
                limit = max(1, min(500, int(limit_vals[0])))
                return (HTTPStatus.OK, self.coordinator.get_audit(limit=limit))

            if upper_method == "POST" and path == "/api/v1/smelting/taps":
                payload = self._decode_json(body)
                commit_key = str(payload.get("commit_key", "")).strip()
                if not commit_key:
                    return (HTTPStatus.BAD_REQUEST, {"error": "commit_key is required"})
                if "watermark_ms" not in payload or "records" not in payload:
                    return (
                        HTTPStatus.BAD_REQUEST,
                        {"error": "watermark_ms and records are required"},
                    )
                watermark_ms = int(payload["watermark_ms"])
                exclude_isolated = bool(payload.get("exclude_isolated", False))
                records = self.coordinator.intake.parse_payload_records(payload["records"])
                trial_rule = self._extract_trial_rule(payload)
                receipt_mode = str(payload.get("receipt_mode", payload.get("mode", "auto")))
                receipt_context = payload.get("receipt_context") or payload.get("policy_context") or payload.get("decision_context")
                now_ms = payload.get("now_ms")
                result = self.coordinator.submit_tap_batch(
                    commit_key=commit_key,
                    records=records,
                    watermark_ms=watermark_ms,
                    exclude_isolated=exclude_isolated,
                    trial_rule=trial_rule,
                    receipt_mode=receipt_mode,
                    receipt_context=receipt_context if isinstance(receipt_context, dict) else None,
                    now_ms=int(now_ms) if now_ms is not None else None,
                )
                return (HTTPStatus.OK, result)

            if upper_method == "POST" and path in (
                "/api/v1/smelting/trial",
                "/api/v1/smelting/trial-calculation",
                "/api/v1/smelting/simulate",
            ):
                payload = self._decode_json(body)
                if "watermark_ms" not in payload or "records" not in payload:
                    return (
                        HTTPStatus.BAD_REQUEST,
                        {"error": "watermark_ms and records are required"},
                    )
                watermark_ms = int(payload["watermark_ms"])
                records = self.coordinator.intake.parse_payload_records(payload["records"])
                trial_rule = self._extract_trial_rule(payload)
                result = self.coordinator.run_trial_calculation(records, watermark_ms, trial_rule)
                return (HTTPStatus.OK, result)

            if upper_method == "POST" and path in (
                "/api/v1/smelting/grade-parity",
                "/api/v1/smelting/grade-equivalence",
                "/api/v1/smelting/mixed-grade-parity",
            ):
                payload = self._decode_json(body)
                if "watermark_ms" not in payload or "records" not in payload:
                    return (
                        HTTPStatus.BAD_REQUEST,
                        {"error": "watermark_ms and records are required"},
                    )
                watermark_ms = int(payload["watermark_ms"])
                records = self.coordinator.intake.parse_payload_records(payload["records"])
                result = self.coordinator.run_grade_equivalence(records, watermark_ms)
                return (HTTPStatus.OK, result)

            if upper_method == "POST" and path in (
                "/api/v1/smelting/receipt-decision",
                "/api/v1/smelting/receipt-policy",
                "/api/v1/smelting/receipts/decision",
            ):
                payload = self._decode_json(body)
                context = payload.get("context") if isinstance(payload.get("context"), dict) else payload
                result = self.coordinator.decide_receipt_issuance(context)
                return (HTTPStatus.OK, result)

            if upper_method == "POST" and path == "/api/v1/smelting/rollback":
                payload = self._decode_json(body)
                target_epoch = int(payload["target_epoch"])
                expected_version = int(payload["expected_version"])
                reason = str(payload.get("reason", "api_rollback"))
                result = self.coordinator.rollback_epoch(
                    target_epoch=target_epoch,
                    expected_version=expected_version,
                    reason=reason,
                )
                return (HTTPStatus.OK, result)

            return (
                HTTPStatus.NOT_FOUND,
                {"error": "not_found", "method": upper_method, "path": path},
            )
        except VersionConflictError as exc:
            return (HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)})
        except EpochNotFoundError as exc:
            return (HTTPStatus.NOT_FOUND, {"error": "epoch_not_found", "detail": str(exc)})
        except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            return (HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)})

    def _decode_json(self, body: bytes) -> dict[str, Any]:
        if not body:
            return {}
        decoded = json.loads(body.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("JSON request body must be an object")
        return decoded

    @staticmethod
    def _extract_trial_rule(payload: dict[str, Any]) -> dict[str, Any] | None:
        """Extract a candidate rule mapping from the several accepted wire shapes."""
        for key in ("trial_rule", "candidate_rule", "new_rule"):
            candidate = payload.get(key)
            if isinstance(candidate, dict):
                return candidate
        trial = payload.get("trial")
        if isinstance(trial, dict):
            for key in ("rule", "trial_rule", "candidate_rule"):
                candidate = trial.get(key)
                if isinstance(candidate, dict):
                    return candidate
            # A bare parameter map inside "trial" is itself the candidate rule.
            if any(field in trial for field in ("flux_clip_norm", "step_rate", "decay_factor", "oxide_alert_ceiling")):
                return trial
        simulation = payload.get("simulation")
        if isinstance(simulation, dict) and any(
            field in simulation
            for field in ("flux_clip_norm", "step_rate", "decay_factor", "oxide_alert_ceiling", "rule")
        ):
            rule = simulation.get("rule")
            return rule if isinstance(rule, dict) else simulation
        return None


def create_http_server(
    host: str,
    port: int,
    coordinator: SmeltingCoordinator | None = None,
) -> ThreadingHTTPServer:
    """Instantiate a ThreadingHTTPServer wired to SmeltingRouter."""
    coord = coordinator or SmeltingCoordinator()
    router = SmeltingRouter(coord)

    class _Handler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = router.dispatch(self.command, self.path, body)
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            self._handle()

        def do_POST(self) -> None:
            self._handle()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), _Handler)
    return server
