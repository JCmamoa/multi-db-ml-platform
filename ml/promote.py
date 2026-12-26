"""Controlled run lifecycle gate: draft -> validated -> promoted -> deprecated."""

from __future__ import annotations

from typing import Any

from processing.observability import StructuredLogger
from processing.storage import ThreeDBStore, fetch_dicts


class PromotionGateError(RuntimeError):
    """Raised when a run fails validation or drift gates and cannot be promoted."""


def validate_and_promote_run(
    store: ThreeDBStore,
    run_id: str,
    pipeline_version: str,
    min_pr_auc: float = 0.35,
    max_holdout_drift_flags: int = 2,
    promote: bool = True,
    logger: StructuredLogger | None = None,
) -> dict[str, Any]:
    """Validate lineage, quality, and holdout drift checks before promoting a run."""
    with store.connect_cleansing() as conn:
        manifests = fetch_dicts(
            conn,
            "SELECT * FROM cleansing_run_manifest WHERE run_id = ? AND pipeline_version = ?",
            (run_id, pipeline_version),
        )
        if not manifests:
            raise PromotionGateError(f"Run not found: run_id={run_id}, pipeline_version={pipeline_version}")
        manifest = manifests[0]

        metrics_rows = fetch_dicts(
            conn,
            """
            SELECT metric_name, metric_value
            FROM ml_evaluation_metrics
            WHERE run_id = ? AND pipeline_version = ? AND evaluation_scope = 'holdout_tuned'
            """,
            (run_id, pipeline_version),
        )
        if not metrics_rows:
            raise PromotionGateError("Missing holdout_tuned evaluation metrics")
        metric_map = {r["metric_name"]: float(r["metric_value"]) for r in metrics_rows}
        pr_auc = metric_map.get("pr_auc", 0.0)

        holdout_drift_flags = conn.execute(
            """
            SELECT COUNT(*) FROM ml_drift_reports
            WHERE run_id = ? AND pipeline_version = ?
              AND comparison_scope = 'train_vs_holdout'
              AND drift_status = 'drift'
            """,
            (run_id, pipeline_version),
        ).fetchone()[0]

        reasons: list[str] = []
        if manifest["rows_output"] <= 0:
            reasons.append("rows_output must be > 0")
        if pr_auc < min_pr_auc:
            reasons.append(f"holdout PR-AUC {pr_auc:.4f} < minimum {min_pr_auc:.4f}")
        if holdout_drift_flags > max_holdout_drift_flags:
            reasons.append(
                f"holdout drift flags {holdout_drift_flags} > max allowed {max_holdout_drift_flags}"
            )
        if reasons:
            raise PromotionGateError("; ".join(reasons))

        if manifest["status"] == "draft":
            conn.execute(
                """
                UPDATE cleansing_run_manifest
                SET status = 'validated', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE run_id = ? AND pipeline_version = ?
                """,
                (run_id, pipeline_version),
            )

        deprecated_runs: list[str] = []
        final_status = "validated"
        if promote:
            prev_promoted = fetch_dicts(
                conn,
                """
                SELECT run_id, pipeline_version FROM cleansing_run_manifest
                WHERE status = 'promoted'
                  AND NOT (run_id = ? AND pipeline_version = ?)
                """,
                (run_id, pipeline_version),
            )
            for prev in prev_promoted:
                conn.execute(
                    """
                    UPDATE cleansing_run_manifest
                    SET status = 'deprecated', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                    WHERE run_id = ? AND pipeline_version = ?
                    """,
                    (prev["run_id"], prev["pipeline_version"]),
                )
                deprecated_runs.append(f"{prev['pipeline_version']}/{prev['run_id']}")

            conn.execute(
                """
                UPDATE cleansing_run_manifest
                SET status = 'promoted', updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
                WHERE run_id = ? AND pipeline_version = ?
                """,
                (run_id, pipeline_version),
            )
            final_status = "promoted"

    result = {
        "run_id": run_id,
        "pipeline_version": pipeline_version,
        "status": final_status,
        "holdout_pr_auc": pr_auc,
        "holdout_drift_flags": int(holdout_drift_flags),
        "deprecated_runs": deprecated_runs,
    }
    if logger is not None:
        logger.info("run_lifecycle_updated", **result)
    return result
