"""Generate high-resolution dashboard screenshots and an animated demo GIF from real run outputs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.patches import FancyBboxPatch
from PIL import Image

from processing.storage import ThreeDBStore, fetch_dicts

BG = "#0f172a"
PANEL = "#1e293b"
BORDER = "#334155"
TEXT = "#f8fafc"
MUTED = "#94a3b8"
ACCENT = "#38bdf8"
GREEN = "#22c55e"
AMBER = "#f59e0b"
RED = "#ef4444"
PURPLE = "#a78bfa"


def _style_fig(title: str, subtitle: str, badge: str) -> tuple[plt.Figure, None]:
    fig = plt.figure(figsize=(14, 7.6), dpi=130, facecolor=BG)
    fig.text(0.03, 0.935, title, color=TEXT, fontsize=19, fontweight="bold")
    fig.text(0.03, 0.90, subtitle, color=MUTED, fontsize=10.5)
    fig.text(
        0.97,
        0.925,
        badge,
        color=BG,
        fontsize=9.5,
        fontweight="bold",
        ha="right",
        va="center",
        bbox={"boxstyle": "round,pad=0.45", "facecolor": GREEN, "edgecolor": "none"},
    )
    fig.text(
        0.03,
        0.02,
        "Synthetic Demo Data (seed=42)  |  github.com/JCmamoa/multi-db-ml-platform  |  MIT License",
        color=MUTED,
        fontsize=8.5,
    )
    return fig, None


def _card(ax: plt.Axes, title: str, value: str, sub: str, color: str = ACCENT) -> None:
    ax.set_facecolor(PANEL)
    for spine in ax.spines.values():
        spine.set_edgecolor(BORDER)
        spine.set_linewidth(1.1)
    ax.set_xticks([])
    ax.set_yticks([])
    ax.text(0.07, 0.74, title, color=MUTED, fontsize=9.5, fontweight="bold", transform=ax.transAxes)
    ax.text(0.07, 0.36, value, color=color, fontsize=20, fontweight="bold", transform=ax.transAxes)
    ax.text(0.07, 0.13, sub, color=MUTED, fontsize=8.5, transform=ax.transAxes)


def generate_visuals(data_dir: Path, out_dir: Path) -> list[Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = json.loads((data_dir / "demo_summary.json").read_text(encoding="utf-8"))
    store = ThreeDBStore(data_dir)
    active = summary["active_promoted"]
    badge = f"PROMOTED  {active['pipeline_version']} / {active['run_id']}"

    with store.connect_cleansing() as conn:
        manifests = fetch_dicts(conn, "SELECT * FROM cleansing_run_manifest ORDER BY pipeline_version ASC")
        variations = fetch_dicts(
            conn,
            "SELECT * FROM extraction_variation_matrix WHERE run_id = ? AND pipeline_version = ? ORDER BY source_id, cleaning_rule",
            (active["run_id"], active["pipeline_version"]),
        )
        drift_ext = fetch_dicts(
            conn,
            "SELECT * FROM ml_drift_reports WHERE run_id = ? AND pipeline_version = ? AND comparison_scope = 'train_vs_external' ORDER BY feature_name",
            (active["run_id"], active["pipeline_version"]),
        )
        attrs = fetch_dicts(
            conn,
            "SELECT * FROM ml_feature_attributions WHERE run_id = ? AND pipeline_version = ? ORDER BY importance_mean ASC",
            (active["run_id"], active["pipeline_version"]),
        )

    ingest_total_rx = sum(x["rows_received"] for x in summary["ingestion"])
    ingest_total_norm = sum(x["rows_normalized"] for x in summary["ingestion"])
    ingest_total_dlq = sum(x["rows_rejected"] for x in summary["ingestion"])
    ingest_total_dups = sum(x["duplicates_skipped"] for x in summary["ingestion"])

    saved: list[Path] = []

    # 1) Overview & 3-DB Lineage
    fig, _ = _style_fig(
        "Multi-DB Pipeline Overview & Lineage Governance",
        "Three physically isolated databases with chunked ingestion, DLQ quarantine, and append-only lifecycle status.",
        badge,
    )
    kpis = [
        ("STAGING RECEIVED", f"{ingest_total_rx:,}", "extracted_db append-only mirror", ACCENT),
        ("BRONZE NORMALIZED", f"{ingest_total_norm:,}", f"{ingest_total_dups} duplicate hashes skipped", GREEN),
        ("DLQ QUARANTINED", f"{ingest_total_dlq:,}", "malformed rows isolated", AMBER),
        ("LEAKAGE BLOCKED", "4 cols", "IBM post-event fields stripped", PURPLE),
    ]
    for i, (t, v, s, c) in enumerate(kpis):
        ax = fig.add_axes([0.03 + i * 0.24, 0.70, 0.22, 0.155])
        _card(ax, t, v, s, c)

    ax_flow = fig.add_axes([0.03, 0.36, 0.51, 0.29], facecolor=PANEL)
    ax_flow.set_xlim(0, 10)
    ax_flow.set_ylim(0, 4)
    ax_flow.axis("off")
    ax_flow.text(0.2, 3.45, "Three-Database Isolation Funnel (Actual Demo Counts)", color=TEXT, fontsize=11, fontweight="bold")
    boxes = [
        (0.25, 1.35, 2.0, 1.5, f"Sources\n3 Public Feeds\n{ingest_total_rx:,} rows", "#1e3a5f", ACCENT),
        (2.75, 1.35, 2.0, 1.5, f"extracted_db\nStaging Mirror\n{ingest_total_rx:,} rows", "#1e3a5f", ACCENT),
        (5.25, 1.35, 2.0, 1.5, f"raw_db\nImmutable Bronze\n{ingest_total_norm:,} rows", "#14532d", GREEN),
        (7.75, 1.35, 2.0, 1.5, f"cleansing_db\nSilver+Gold+ML\n{active['run_id'][-7:]}", "#3b0764", PURPLE),
    ]
    for x, y, w, h, lbl, fc, ec in boxes:
        ax_flow.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.1", facecolor=fc, edgecolor=ec, lw=1.6))
        ax_flow.text(x + w / 2, y + h / 2, lbl, color=TEXT, fontsize=8.3, ha="center", va="center", fontweight="bold")
    for x0 in (2.3, 4.8, 7.3):
        ax_flow.annotate("", xy=(x0 + 0.42, 2.1), xytext=(x0, 2.1), arrowprops={"arrowstyle": "->", "color": MUTED, "lw": 2})
    ax_flow.add_patch(FancyBboxPatch((3.9, 0.25), 2.5, 0.65, boxstyle="round,pad=0.08", facecolor="#451a03", edgecolor=AMBER, lw=1.3))
    ax_flow.text(5.15, 0.57, f"DLQ Quarantine: {ingest_total_dlq} rows", color=AMBER, fontsize=8.6, ha="center", va="center", fontweight="bold")

    ax_src = fig.add_axes([0.66, 0.36, 0.31, 0.29], facecolor=PANEL)
    sources = [x["source_id"] for x in summary["ingestion"]]
    rx_vals = [x["rows_received"] for x in summary["ingestion"]]
    norm_vals = [x["rows_normalized"] for x in summary["ingestion"]]
    y_pos = np.arange(len(sources))
    ax_src.barh(y_pos + 0.17, rx_vals, height=0.32, color=ACCENT, label="Received")
    ax_src.barh(y_pos - 0.17, norm_vals, height=0.32, color=GREEN, label="Normalized")
    ax_src.set_yticks(y_pos)
    ax_src.set_yticklabels(sources, color=TEXT, fontsize=9)
    ax_src.tick_params(colors=MUTED)
    ax_src.set_title("Rows by Source (Staging vs Bronze)", color=TEXT, fontsize=10.5, fontweight="bold", pad=8)
    ax_src.legend(facecolor=PANEL, edgecolor=BORDER, labelcolor=TEXT, fontsize=8)
    for sp in ("top", "right"):
        ax_src.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax_src.spines[sp].set_edgecolor(BORDER)

    ax_tbl = fig.add_axes([0.03, 0.08, 0.94, 0.22], facecolor=PANEL)
    ax_tbl.axis("off")
    ax_tbl.text(0.01, 0.86, "Append-Only Run Lifecycle Manifest (cleansing_run_manifest)", color=TEXT, fontsize=11, fontweight="bold", transform=ax_tbl.transAxes)
    cols = ["pipeline_version", "run_id", "status", "cleaning_rule", "rows_input", "rows_output", "rows_dlq", "filter_hash"]
    header_x = [0.01, 0.14, 0.31, 0.43, 0.60, 0.70, 0.80, 0.88]
    for x, c in zip(header_x, cols, strict=True):
        ax_tbl.text(x, 0.64, c, color=ACCENT, fontsize=9, fontweight="bold", transform=ax_tbl.transAxes)
    for r_i, m in enumerate(manifests):
        yy = 0.42 - r_i * 0.22
        st_color = GREEN if m["status"] == "promoted" else AMBER
        for x, c in zip(header_x, cols, strict=True):
            ax_tbl.text(
                x,
                yy,
                str(m[c]),
                color=st_color if c == "status" else TEXT,
                fontsize=9.2,
                fontweight="bold" if c == "status" else "normal",
                transform=ax_tbl.transAxes,
            )

    p1 = out_dir / "01_overview_and_lineage.png"
    fig.savefig(p1, facecolor=BG)
    plt.close(fig)
    saved.append(p1)

    # 2) Extraction Variation Matrix
    fig, _ = _style_fig(
        "Extraction Variation Matrix",
        "Automated comparison across source_id x cleaning_rule (row counts, null rates, and deltas vs baseline_strict).",
        badge,
    )
    ax1 = fig.add_axes([0.05, 0.16, 0.43, 0.66], facecolor=PANEL)
    ax2 = fig.add_axes([0.53, 0.16, 0.44, 0.66], facecolor=PANEL)

    src_list = sorted({v["source_id"] for v in variations})
    rules = ["baseline_strict", "dedup_impute_median", "winsorize_outliers"]
    x_idx = np.arange(len(src_list))
    w = 0.25
    colors = [MUTED, ACCENT, GREEN]
    for i, rule in enumerate(rules):
        vals = [next(v["null_rate"] * 100 for v in variations if v["source_id"] == s and v["cleaning_rule"] == rule) for s in src_list]
        ax1.bar(x_idx + (i - 1) * w, vals, width=w, color=colors[i], label=rule)
    ax1.set_xticks(x_idx)
    ax1.set_xticklabels(src_list, color=TEXT, fontsize=9)
    ax1.set_ylabel("Missing Cell Rate (%)", color=MUTED, fontsize=10)
    ax1.set_title("Null Rate by Source & Cleaning Rule", color=TEXT, fontsize=12, fontweight="bold", pad=12)
    ax1.tick_params(colors=MUTED)
    ax1.legend(facecolor=PANEL, edgecolor=BORDER, labelcolor=TEXT, fontsize=8.5)
    for sp in ("top", "right"):
        ax1.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax1.spines[sp].set_edgecolor(BORDER)

    mat = np.zeros((len(src_list), len(rules)))
    for i, s in enumerate(src_list):
        for j, r in enumerate(rules):
            mat[i, j] = next(v["row_count"] for v in variations if v["source_id"] == s and v["cleaning_rule"] == r)
    im = ax2.imshow(mat, cmap="Blues", aspect="auto")
    ax2.set_xticks(range(len(rules)))
    ax2.set_xticklabels(rules, color=TEXT, fontsize=8.5, rotation=10)
    ax2.set_yticks(range(len(src_list)))
    ax2.set_yticklabels(src_list, color=TEXT, fontsize=9)
    ax2.set_title("Output Row Count Matrix", color=TEXT, fontsize=12, fontweight="bold", pad=12)
    for i in range(len(src_list)):
        for j in range(len(rules)):
            churn_r = next(v["churn_rate"] for v in variations if v["source_id"] == src_list[i] and v["cleaning_rule"] == rules[j])
            ax2.text(
                j,
                i,
                f"{int(mat[i, j])} rows\nchurn {churn_r * 100:.1f}%",
                ha="center",
                va="center",
                color=TEXT if mat[i, j] >= mat.mean() else BG,
                fontsize=9,
                fontweight="bold",
            )
    cbar = fig.colorbar(im, ax=ax2, fraction=0.046, pad=0.04)
    cbar.ax.tick_params(colors=MUTED)

    p2 = out_dir / "02_extraction_variations.png"
    fig.savefig(p2, facecolor=BG)
    plt.close(fig)
    saved.append(p2)

    # 3) ML Metrics, Drift & Attributions
    ml_v2 = summary["runs"]["v2"]["ml"]
    fig, _ = _style_fig(
        "Batch ML Evaluation, Drift Monitoring & Attributions",
        f"Selected: {ml_v2['selected_estimator']}  |  OOF cost-tuned threshold: {ml_v2['tuned_threshold']:.2f} (FN=5, FP=1)",
        badge,
    )
    ax_m = fig.add_axes([0.05, 0.50, 0.44, 0.34], facecolor=PANEL)
    scopes = ["Holdout @0.50", f"Holdout @{ml_v2['tuned_threshold']:.2f}", "External @0.50", f"External @{ml_v2['tuned_threshold']:.2f}"]
    pr_vals = [
        ml_v2["holdout_default"]["pr_auc"],
        ml_v2["holdout_tuned"]["pr_auc"],
        ml_v2["external_default"]["pr_auc"],
        ml_v2["external_tuned"]["pr_auc"],
    ]
    rec_vals = [
        ml_v2["holdout_default"]["recall"],
        ml_v2["holdout_tuned"]["recall"],
        ml_v2["external_default"]["recall"],
        ml_v2["external_tuned"]["recall"],
    ]
    xx = np.arange(len(scopes))
    ax_m.bar(xx - 0.17, pr_vals, width=0.33, color=ACCENT, label="PR-AUC")
    ax_m.bar(xx + 0.17, rec_vals, width=0.33, color=GREEN, label="Recall")
    ax_m.set_xticks(xx)
    ax_m.set_xticklabels(scopes, color=TEXT, fontsize=8.3, rotation=10)
    ax_m.set_ylim(0, 1.05)
    ax_m.tick_params(colors=MUTED)
    ax_m.set_title("Holdout vs Shifted External Performance", color=TEXT, fontsize=11, fontweight="bold", pad=8)
    ax_m.legend(facecolor=PANEL, edgecolor=BORDER, labelcolor=TEXT, fontsize=8)
    for sp in ("top", "right"):
        ax_m.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax_m.spines[sp].set_edgecolor(BORDER)

    ax_cv = fig.add_axes([0.55, 0.50, 0.42, 0.34], facecolor=PANEL)
    cands = list(ml_v2["cv_scores"].keys())
    cv_pr = [ml_v2["cv_scores"][c]["pr_auc"] for c in cands]
    cv_roc = [ml_v2["cv_scores"][c]["roc_auc"] for c in cands]
    xc = np.arange(len(cands))
    ax_cv.bar(xc - 0.17, cv_pr, width=0.33, color=PURPLE, label="5-Fold CV PR-AUC")
    ax_cv.bar(xc + 0.17, cv_roc, width=0.33, color=AMBER, label="5-Fold CV ROC-AUC")
    ax_cv.set_xticks(xc)
    ax_cv.set_xticklabels([c.replace("_", "\n") for c in cands], color=TEXT, fontsize=8.5)
    ax_cv.set_ylim(0, 1.05)
    ax_cv.tick_params(colors=MUTED)
    ax_cv.set_title("Stratified CV Candidate Selection", color=TEXT, fontsize=11, fontweight="bold", pad=8)
    ax_cv.legend(facecolor=PANEL, edgecolor=BORDER, labelcolor=TEXT, fontsize=8)
    for sp in ("top", "right"):
        ax_cv.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax_cv.spines[sp].set_edgecolor(BORDER)

    ax_dr = fig.add_axes([0.13, 0.10, 0.36, 0.30], facecolor=PANEL)
    num_drift = [d for d in drift_ext if d["psi"] is not None]
    d_names = [d["feature_name"] for d in num_drift]
    d_psi = [float(d["psi"]) for d in num_drift]
    d_colors = [RED if d["drift_status"] == "drift" else GREEN for d in num_drift]
    y_dr = np.arange(len(d_names))
    ax_dr.barh(y_dr, d_psi, color=d_colors)
    ax_dr.axvline(0.20, color=AMBER, linestyle="--", lw=1.4, label="PSI Threshold (0.20)")
    ax_dr.set_yticks(y_dr)
    ax_dr.set_yticklabels(d_names, color=TEXT, fontsize=8.5)
    ax_dr.tick_params(axis="x", colors=MUTED, labelsize=8.5)
    ax_dr.set_title("External Source Drift (PSI — Red = Flagged)", color=TEXT, fontsize=10.5, fontweight="bold", pad=8)
    ax_dr.legend(facecolor=PANEL, edgecolor=BORDER, labelcolor=TEXT, fontsize=8)
    for sp in ("top", "right"):
        ax_dr.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax_dr.spines[sp].set_edgecolor(BORDER)

    ax_at = fig.add_axes([0.61, 0.10, 0.36, 0.30], facecolor=PANEL)
    a_names = [a["feature_name"] for a in attrs]
    a_vals = [float(a["importance_mean"]) for a in attrs]
    y_at = np.arange(len(a_names))
    ax_at.barh(y_at, a_vals, color=ACCENT)
    ax_at.set_yticks(y_at)
    ax_at.set_yticklabels(a_names, color=TEXT, fontsize=8.5)
    ax_at.tick_params(axis="x", colors=MUTED, labelsize=8.5)
    ax_at.set_title("Holdout Permutation Importance (PR-AUC)", color=TEXT, fontsize=10.5, fontweight="bold", pad=8)
    for sp in ("top", "right"):
        ax_at.spines[sp].set_visible(False)
    for sp in ("bottom", "left"):
        ax_at.spines[sp].set_edgecolor(BORDER)

    p3 = out_dir / "03_ml_metrics_and_drift.png"
    fig.savefig(p3, facecolor=BG)
    plt.close(fig)
    saved.append(p3)

    # 4) Run Diff & Async Exports
    diff = summary["run_diff"]
    exp = summary["export"]
    fig, _ = _style_fig(
        "Historical Run Diff & Async Export Audit",
        "Side-by-side comparison of deprecated v1.0.0 vs promoted v1.1.0, plus verified multi-sheet export manifest.",
        badge,
    )
    ax_df = fig.add_axes([0.04, 0.14, 0.50, 0.68], facecolor=PANEL)
    ax_df.axis("off")
    ax_df.text(0.04, 0.92, "Side-by-Side Holdout Diff (v1.0.0 -> v1.1.0)", color=TEXT, fontsize=12, fontweight="bold", transform=ax_df.transAxes)
    headers = [("Metric", 0.04), ("v1.0.0 (dep.)", 0.42), ("v1.1.0 (prom.)", 0.62), ("Delta", 0.82)]
    for lbl, x in headers:
        ax_df.text(x, 0.83, lbl, color=ACCENT, fontsize=9.5, fontweight="bold", transform=ax_df.transAxes)
    show_keys = ["pr_auc", "roc_auc", "precision", "recall", "f1", "business_cost", "false_negatives", "false_positives"]
    int_keys = {"business_cost", "false_negatives", "false_positives", "true_positives", "true_negatives"}
    for i, k in enumerate(show_keys):
        m = diff["holdout_tuned_metrics"][k]
        yy = 0.73 - i * 0.08
        is_int = k in int_keys
        delta_color = GREEN if (k == "business_cost" and m["delta_b_minus_a"] <= 0) or (k != "business_cost" and m["delta_b_minus_a"] >= 0) else MUTED
        ax_df.text(0.04, yy, k, color=TEXT, fontsize=9.5, transform=ax_df.transAxes)
        ax_df.text(0.42, yy, f"{m['run_a']:.0f}" if is_int else f"{m['run_a']:.4f}", color=MUTED, fontsize=9.5, transform=ax_df.transAxes)
        ax_df.text(0.62, yy, f"{m['run_b']:.0f}" if is_int else f"{m['run_b']:.4f}", color=TEXT, fontsize=9.5, transform=ax_df.transAxes)
        ax_df.text(0.82, yy, f"{m['delta_b_minus_a']:+.0f}" if is_int else f"{m['delta_b_minus_a']:+.4f}", color=delta_color, fontsize=9.5, fontweight="bold", transform=ax_df.transAxes)

    ax_ex = fig.add_axes([0.58, 0.14, 0.39, 0.68], facecolor=PANEL)
    ax_ex.axis("off")
    ax_ex.text(0.05, 0.92, "Async Export Sidecar Manifest", color=TEXT, fontsize=12, fontweight="bold", transform=ax_ex.transAxes)
    items: list[tuple[str, Any]] = [
        ("Workbook (.xlsx)", exp["xlsx_file"]),
        ("XLSX Engine", exp["xlsx_engine"]),
        ("Sheets", "Executive_Summary, Extraction_Variations,"),
        ("", "ML_Predictions_Sample, Run_Audit"),
        ("Snapshot", f"{exp['snapshot_file']} ({exp['snapshot_format']})"),
        ("Filter Hash", exp["filter_hash"]),
        ("Predictions Exported", f"{exp['prediction_rows_total']:,} total / {exp['prediction_rows_sampled']} sample"),
        ("Variation Matrix Rows", str(exp["variation_rows"])),
        ("Drift Audit Rows", str(exp["drift_rows"])),
        ("XLSX SHA-256", f"{exp['xlsx_sha256'][:20]}..."),
        ("Prometheus Metrics", "runtime_data/metrics/pipeline.prom"),
        ("Structured Events", "runtime_data/logs/pipeline_events.jsonl"),
    ]
    for i, (k, v) in enumerate(items):
        yy = 0.82 - i * 0.062
        if k:
            ax_ex.text(0.05, yy, k, color=ACCENT, fontsize=8.8, fontweight="bold", transform=ax_ex.transAxes)
        ax_ex.text(0.42, yy, str(v), color=TEXT, fontsize=8.5, transform=ax_ex.transAxes)

    p4 = out_dir / "04_run_diff_and_exports.png"
    fig.savefig(p4, facecolor=BG)
    plt.close(fig)
    saved.append(p4)

    # Animated GIF cycling through the 4 real screenshots
    frames = [Image.open(p).convert("P", palette=Image.Palette.ADAPTIVE) for p in saved]
    gif_path = out_dir / "platform_demo.gif"
    frames[0].save(
        gif_path,
        save_all=True,
        append_images=frames[1:],
        duration=2200,
        loop=0,
        optimize=True,
    )
    saved.append(gif_path)
    return saved


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate demo screenshots and animated GIF.")
    parser.add_argument("--data-dir", type=Path, default=Path("runtime_data"))
    parser.add_argument("--out-dir", type=Path, default=Path("docs/assets"))
    args = parser.parse_args()
    paths = generate_visuals(args.data_dir, args.out_dir)
    for p in paths:
        print(f"Generated {p} ({p.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
