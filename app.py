"""ShelfPulse - Streamlit Monitoring & Analytics Dashboard for Philippine FMCG Retail ETL."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# Ensure src/ is importable on Streamlit Community Cloud even without editable install
SRC_DIR = Path(__file__).resolve().parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from shelfpulse.config import GeneratorConfig, PipelineConfig  # noqa: E402
from shelfpulse.generator import generate_dataset  # noqa: E402
from shelfpulse.pipeline import ShelfPulsePipeline  # noqa: E402

# --- Color Palette ---
PRIMARY = "#0D9488"     # Teal
SECONDARY = "#2563EB"   # Royal Blue
SUCCESS = "#10B981"     # Emerald
WARNING = "#F59E0B"     # Amber
DANGER = "#EF4444"      # Coral Red
SLATE = "#334155"       # Slate

PALETTE = ["#0D9488", "#2563EB", "#F59E0B", "#8B5CF6", "#EC4899", "#14B8A6"]

st.set_page_config(
    page_title="ShelfPulse | FMCG ETL & Data Quality Monitor",
    page_icon="📦",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Subtle custom styling for crisp KPI cards and headers
st.markdown(
    """
    <style>
    .block-container { padding-top: 1.5rem; padding-bottom: 2rem; }
    div[data-testid="stMetric"] {
        background-color: rgba(15, 23, 42, 0.04);
        border: 1px solid rgba(148, 163, 184, 0.25);
        border-radius: 10px;
        padding: 12px 16px;
    }
    .sp-badge {
        display: inline-block;
        padding: 2px 10px;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 600;
        background: rgba(13, 148, 136, 0.14);
        color: #0D9488;
        margin-left: 8px;
        vertical-align: middle;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def get_pipeline() -> ShelfPulsePipeline:
    return ShelfPulsePipeline(PipelineConfig())


def warehouse_has_runs(warehouse_path: Path) -> bool:
    if not warehouse_path.exists():
        return False
    try:
        conn = duckdb.connect(str(warehouse_path), read_only=True)
        cnt = conn.execute("SELECT COUNT(*) FROM meta.pipeline_runs;").fetchone()[0]
        conn.close()
        return cnt > 0
    except Exception:
        return False


def ensure_bootstrapped(pipeline: ShelfPulsePipeline) -> None:
    """Auto-generate synthetic data and run the pipeline on first load so the app is never blank."""
    if not warehouse_has_runs(pipeline.warehouse_path):
        with st.spinner("Initializing ShelfPulse warehouse with 30 days of synthetic Philippine FMCG data..."):
            pipeline.run(auto_generate_if_empty=True)


def query_df(warehouse_path: Path, sql: str, params: list | None = None) -> pd.DataFrame:
    conn = duckdb.connect(str(warehouse_path), read_only=True)
    try:
        if params:
            return conn.execute(sql, params).df()
        return conn.execute(sql).df()
    finally:
        conn.close()


def render_dq_gauge(score: float) -> go.Figure:
    bar_color = SUCCESS if score >= 95 else (WARNING if score >= 85 else DANGER)
    fig = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=score,
            number={"suffix": "%", "valueformat": ".2f"},
            title={"text": "Latest Run DQ Score", "font": {"size": 15}},
            gauge={
                "axis": {"range": [0, 100], "tickwidth": 1},
                "bar": {"color": bar_color},
                "bgcolor": "rgba(148, 163, 184, 0.15)",
                "steps": [
                    {"range": [0, 85], "color": "rgba(239, 68, 68, 0.14)"},
                    {"range": [85, 95], "color": "rgba(245, 158, 11, 0.14)"},
                    {"range": [95, 100], "color": "rgba(16, 185, 129, 0.14)"},
                ],
                "threshold": {
                    "line": {"color": SLATE, "width": 2},
                    "thickness": 0.75,
                    "value": 95,
                },
            },
        )
    )
    fig.update_layout(height=240, margin=dict(l=20, r=20, t=40, b=10))
    return fig


def main() -> None:
    pipeline = get_pipeline()
    ensure_bootstrapped(pipeline)

    # --- Sidebar Controls ---
    with st.sidebar:
        st.title("📦 ShelfPulse")
        st.caption("Philippine FMCG Medallion ETL & Data Quality Platform (Synthetic Data)")
        st.divider()

        st.subheader("Pipeline Controls")
        if st.button("Generate data", width="stretch", help="Regenerate 30 days of synthetic raw files"):
            with st.spinner("Generating 30 days of synthetic FMCG files..."):
                info = generate_dataset(pipeline.raw_dir, GeneratorConfig())
            st.success(f"Generated {info['files_written']} files ({info['total_transaction_rows']:,} rows).")
            st.rerun()

        if st.button("Run pipeline", type="primary", width="stretch", help="Run incremental medallion ETL"):
            with st.spinner("Running ShelfPulse ETL pipeline..."):
                summary = pipeline.run(inject_bad_data=False)
            st.success(
                f"Run `{summary.run_id}` finished: {summary.files_ingested} new files, "
                f"{summary.rows_out:,} clean, {summary.rows_quarantined:,} quarantined."
            )
            st.rerun()

        if st.button(
            "Run with injected bad data",
            width="stretch",
            help="Drop a high-defect batch and run the pipeline to test DQ alerts and quarantine",
        ):
            with st.spinner("Injecting bad data batch and running ETL..."):
                summary = pipeline.run(inject_bad_data=True)
            st.warning(
                f"Injected bad batch! {summary.rows_quarantined:,} rows quarantined | "
                f"DQ Score: {summary.dq_score:.2f}%"
            )
            st.rerun()

        if st.button(
            "Reset warehouse",
            width="stretch",
            help="Wipe DuckDB warehouse and rebuild from raw data",
        ):
            with st.spinner("Resetting warehouse and rebuilding from scratch..."):
                pipeline.reset_warehouse(clear_raw_data=True)
                pipeline.run(auto_generate_if_empty=True)
            st.info("Warehouse reset and rebuilt cleanly.")
            st.rerun()

        st.divider()
        st.caption(f"Warehouse: `{pipeline.warehouse_path.name}`")
        st.caption(f"Storage Backend: `{pipeline.config.storage.backend}`")

    # --- Header ---
    st.markdown(
        '<h1>ShelfPulse Monitoring Dashboard <span class="sp-badge">100% Synthetic PH FMCG Data</span></h1>',
        unsafe_allow_html=True,
    )

    wh = pipeline.warehouse_path
    runs_df = query_df(wh, "SELECT * FROM meta.pipeline_runs ORDER BY started_at DESC;")
    steps_df = query_df(wh, "SELECT * FROM meta.pipeline_steps ORDER BY recorded_at ASC;")
    dq_df = query_df(wh, "SELECT * FROM meta.dq_results ORDER BY evaluated_at DESC;")
    quar_df = query_df(wh, "SELECT * FROM silver.quarantine ORDER BY quarantined_at DESC;")

    # Cumulative layer row counts
    bronze_sup = query_df(wh, "SELECT COUNT(*) AS c FROM bronze.pos_supermarket_raw;")["c"].iloc[0]
    bronze_cnv = query_df(wh, "SELECT COUNT(*) AS c FROM bronze.pos_convenience_raw;")["c"].iloc[0]
    bronze_eco = query_df(wh, "SELECT COUNT(*) AS c FROM bronze.ecommerce_orders_raw;")["c"].iloc[0]
    bronze_total = int(bronze_sup + bronze_cnv + bronze_eco)
    silver_sales_cnt = int(query_df(wh, "SELECT COUNT(*) AS c FROM silver.sales;")["c"].iloc[0])
    quarantine_cnt = int(len(quar_df))
    gold_fact_cnt = int(query_df(wh, "SELECT COUNT(*) AS c FROM gold.fact_sales;")["c"].iloc[0])

    # --- Tabs ---
    tab_overview, tab_runs, tab_dq, tab_quar, tab_lineage, tab_bi = st.tabs(
        [
            "Overview",
            "Pipeline Runs",
            "Data Quality",
            "Quarantine Explorer",
            "Layer Lineage",
            "Business Insights",
        ]
    )

    # =========================================================================
    # TAB 1: OVERVIEW
    # =========================================================================
    with tab_overview:
        latest = runs_df.iloc[0]
        latest_score = float(latest["dq_score"]) if pd.notna(latest["dq_score"]) else 100.0

        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Latest Run Status", str(latest["status"]))
        c2.metric("Total Bronze Txns", f"{bronze_total:,}")
        c3.metric("Clean Silver Sales", f"{silver_sales_cnt:,}")
        c4.metric("Quarantined Violations", f"{quarantine_cnt:,}")
        c5.metric("Total Pipeline Runs", f"{len(runs_df):,}")

        col_gauge, col_hist = st.columns([1, 2])
        with col_gauge:
            st.plotly_chart(render_dq_gauge(latest_score), width="stretch")
            st.caption(f"Latest Run ID: `{latest['run_id']}`")

        with col_hist:
            st.subheader("Run History - Rows In vs Clean vs Quarantined")
            hist = runs_df.sort_values("started_at", ascending=True).copy()
            hist["run_label"] = hist["run_id"].str.slice(-13)
            fig_hist = go.Figure()
            fig_hist.add_trace(
                go.Bar(name="Rows In", x=hist["run_label"], y=hist["rows_in"], marker_color=SECONDARY)
            )
            fig_hist.add_trace(
                go.Bar(name="Clean Out", x=hist["run_label"], y=hist["rows_out"], marker_color=SUCCESS)
            )
            fig_hist.add_trace(
                go.Bar(name="Quarantined", x=hist["run_label"], y=hist["rows_quarantined"], marker_color=DANGER)
            )
            fig_hist.update_layout(
                barmode="group",
                height=280,
                margin=dict(l=10, r=10, t=20, b=20),
                xaxis_title="Run ID",
                yaxis_title="Row Count",
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
            st.plotly_chart(fig_hist, width="stretch")

    # =========================================================================
    # TAB 2: PIPELINE RUNS
    # =========================================================================
    with tab_runs:
        st.subheader("Pipeline Run History")
        display_runs = runs_df[
            ["run_id", "started_at", "finished_at", "status", "rows_in", "rows_out", "rows_quarantined", "dq_score"]
        ].copy()
        st.dataframe(display_runs, width="stretch", hide_index=True)

        st.subheader("Step Execution Breakdown")
        for _, run_row in runs_df.head(10).iterrows():
            rid = run_row["run_id"]
            label = (
                f"{rid}  |  {run_row['status']}  |  "
                f"In: {int(run_row['rows_in']):,}  |  "
                f"Out: {int(run_row['rows_out']):,}  |  "
                f"Quarantined: {int(run_row['rows_quarantined']):,}  |  "
                f"DQ: {float(run_row['dq_score'] or 0):.2f}%"
            )
            with st.expander(label, expanded=(rid == runs_df.iloc[0]["run_id"])):
                run_steps = steps_df[steps_df["run_id"] == rid][
                    ["step_name", "attempt", "status", "duration_ms", "rows_in", "rows_out", "rows_quarantined", "message"]
                ]
                if not run_steps.empty:
                    st.dataframe(run_steps, width="stretch", hide_index=True)
                    fig_dur = px.bar(
                        run_steps,
                        x="duration_ms",
                        y="step_name",
                        orientation="h",
                        color="status",
                        color_discrete_map={"SUCCESS": PRIMARY, "FAILED": DANGER},
                        title="Step Duration (ms)",
                    )
                    fig_dur.update_layout(height=260, margin=dict(l=10, r=10, t=35, b=10), yaxis=dict(autorange="reversed"))
                    st.plotly_chart(fig_dur, width="stretch")
                elif pd.notna(run_row["step_details_json"]):
                    st.json(json.loads(run_row["step_details_json"]))

    # =========================================================================
    # TAB 3: DATA QUALITY
    # =========================================================================
    with tab_dq:
        st.subheader("Declarative Data Quality Monitoring")
        f_col1, f_col2 = st.columns(2)
        with f_col1:
            selected_run = st.selectbox("Select Run", options=runs_df["run_id"].tolist(), index=0)
        with f_col2:
            severity_filter = st.multiselect(
                "Severity Filter",
                options=["error", "warn"],
                default=["error", "warn"],
            )

        run_dq = dq_df[(dq_df["run_id"] == selected_run) & (dq_df["severity"].isin(severity_filter))].copy()

        col_bar, col_trend = st.columns(2)
        with col_bar:
            st.markdown("#### Failure Rate by Rule (%)")
            if not run_dq.empty:
                chart_df = run_dq.copy()
                chart_df["failure_pct"] = chart_df["failure_rate"] * 100.0
                chart_df = chart_df.sort_values("failure_pct", ascending=True)
                fig_fr = px.bar(
                    chart_df,
                    x="failure_pct",
                    y="rule",
                    orientation="h",
                    color="status",
                    color_discrete_map={"PASS": SUCCESS, "WARN": WARNING, "FAIL": DANGER},
                    hover_data=["table_name", "passed_count", "failed_count", "severity"],
                )
                fig_fr.update_layout(
                    height=380,
                    margin=dict(l=10, r=10, t=10, b=10),
                    xaxis_title="Failure Rate (%)",
                    yaxis_title="",
                )
                st.plotly_chart(fig_fr, width="stretch")
            else:
                st.info("No DQ rule results match the current filter.")

        with col_trend:
            st.markdown("#### DQ Score Trend Across Runs")
            trend_df = runs_df.sort_values("started_at", ascending=True).copy()
            trend_df["run_label"] = trend_df["run_id"].str.slice(-13)
            fig_trend = px.line(
                trend_df,
                x="run_label",
                y="dq_score",
                markers=True,
                color_discrete_sequence=[PRIMARY],
            )
            fig_trend.add_hline(y=95, line_dash="dash", line_color=WARNING, annotation_text="95% SLA")
            fig_trend.update_layout(
                height=380,
                margin=dict(l=10, r=10, t=10, b=10),
                xaxis_title="Run ID",
                yaxis_title="DQ Score (%)",
                yaxis=dict(range=[0, 105]),
            )
            st.plotly_chart(fig_trend, width="stretch")

        st.markdown("#### Rule Evaluation Details")
        if not run_dq.empty:
            st.dataframe(
                run_dq[
                    [
                        "rule",
                        "table_name",
                        "column_name",
                        "rule_type",
                        "severity",
                        "passed_count",
                        "failed_count",
                        "failure_rate",
                        "status",
                        "details",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )

    # =========================================================================
    # TAB 4: QUARANTINE EXPLORER
    # =========================================================================
    with tab_quar:
        st.subheader("Quarantine Explorer")
        if quar_df.empty:
            st.success("Zero quarantined records in the warehouse. Click 'Run with injected bad data' in the sidebar to test quarantine routing.")
        else:
            q1, q2, q3 = st.columns(3)
            with q1:
                rule_opts = ["All"] + sorted(quar_df["rule_name"].dropna().unique().tolist())
                sel_rule = st.selectbox("Filter by Rule", rule_opts)
            with q2:
                tbl_opts = ["All"] + sorted(quar_df["source_table"].dropna().unique().tolist())
                sel_tbl = st.selectbox("Filter by Table", tbl_opts)
            with q3:
                run_opts = ["All"] + sorted(quar_df["run_id"].dropna().unique().tolist(), reverse=True)
                sel_qrun = st.selectbox("Filter by Run", run_opts)

            filtered_q = quar_df.copy()
            if sel_rule != "All":
                filtered_q = filtered_q[filtered_q["rule_name"] == sel_rule]
            if sel_tbl != "All":
                filtered_q = filtered_q[filtered_q["source_table"] == sel_tbl]
            if sel_qrun != "All":
                filtered_q = filtered_q[filtered_q["run_id"] == sel_qrun]

            st.caption(f"Showing {len(filtered_q):,} quarantined rule violations.")
            st.dataframe(
                filtered_q[
                    [
                        "quarantined_at",
                        "run_id",
                        "source_table",
                        "source_file",
                        "transaction_id",
                        "rule_name",
                        "severity",
                        "reason",
                        "raw_payload",
                    ]
                ],
                width="stretch",
                hide_index=True,
            )

            csv_bytes = filtered_q.to_csv(index=False).encode("utf-8")
            st.download_button(
                label="Download Filtered Quarantine CSV",
                data=csv_bytes,
                file_name="shelfpulse_quarantine.csv",
                mime="text/csv",
            )

    # =========================================================================
    # TAB 5: LAYER LINEAGE
    # =========================================================================
    with tab_lineage:
        st.subheader("Medallion Architecture Lineage & Volume Funnel")
        col_fun, col_dag = st.columns([1, 1.3])

        with col_fun:
            st.markdown("#### Row Volume Funnel (Bronze → Silver → Gold)")
            funnel_fig = go.Figure(
                go.Funnel(
                    y=[
                        "Bronze (Raw Landed Txns)",
                        "Silver (Clean Standardized Sales)",
                        "Gold (fact_sales Star Schema)",
                    ],
                    x=[bronze_total, silver_sales_cnt, gold_fact_cnt],
                    textinfo="value+percent initial",
                    marker={"color": [SECONDARY, PRIMARY, SUCCESS]},
                )
            )
            funnel_fig.update_layout(height=360, margin=dict(l=10, r=10, t=20, b=10))
            st.plotly_chart(funnel_fig, width="stretch")

            st.caption(
                f"Quarantined violations diverted from Silver: **{quarantine_cnt:,}** | "
                f"Supermarket: {bronze_sup:,}, Convenience: {bronze_cnv:,}, E-Commerce: {bronze_eco:,}"
            )

        with col_dag:
            st.markdown("#### End-to-End Medallion Lineage Graph")
            dot_graph = f"""
            digraph ShelfPulse {{
                rankdir=LR;
                node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=10];

                subgraph cluster_sources {{
                    label="Raw Sources (data/raw/)";
                    style=dashed;
                    color="#94A3B8";
                    src_sup [label="POS Supermarket CSV\\n({bronze_sup:,} rows)", fillcolor="#E2E8F0"];
                    src_cnv [label="POS Convenience CSV\\n({bronze_cnv:,} rows)", fillcolor="#E2E8F0"];
                    src_eco [label="E-Commerce JSONL\\n({bronze_eco:,} rows)", fillcolor="#E2E8F0"];
                    src_mst [label="Master CSVs\\n(Products & Stores)", fillcolor="#E2E8F0"];
                }}

                bronze [label="Bronze Layer\\nAppend-Only + SHA-256\\n({bronze_total:,} txns)", fillcolor="#DBEAFE"];
                dq [label="DQ Gate\\n(config/dq_rules.yaml)", shape=diamond, fillcolor="#FEF3C7"];
                quar [label="silver.quarantine\\n({quarantine_cnt:,} violations)", fillcolor="#FEE2E2"];
                silver [label="Silver Layer\\nsilver.sales\\n({silver_sales_cnt:,} clean)", fillcolor="#CCFBF1"];
                gold_fact [label="Gold Star Schema\\nfact_sales + dims\\n({gold_fact_cnt:,} rows)", fillcolor="#D1FAE5"];
                gold_marts [label="Gold Marts\\nCategory / Region / Top SKUs", fillcolor="#A7F3D0"];

                src_sup -> bronze;
                src_cnv -> bronze;
                src_eco -> bronze;
                src_mst -> bronze;
                bronze -> dq;
                dq -> quar [label="fail (error)", color="#EF4444"];
                dq -> silver [label="pass", color="#10B981"];
                silver -> gold_fact;
                gold_fact -> gold_marts;
            }}
            """
            st.graphviz_chart(dot_graph, width="stretch")

    # =========================================================================
    # TAB 6: BUSINESS INSIGHTS (GOLD MARTS ONLY)
    # =========================================================================
    with tab_bi:
        st.subheader("Philippine FMCG Retail Insights (Gold Marts Only)")

        cat_df = query_df(wh, "SELECT * FROM gold.daily_sales_by_category ORDER BY sale_date ASC;")
        reg_df = query_df(wh, "SELECT * FROM gold.sales_by_region_channel;")
        top_df = query_df(wh, "SELECT * FROM gold.top_skus LIMIT 10;")

        total_rev = float(reg_df["total_revenue_php"].sum()) if not reg_df.empty else 0.0
        total_units = int(reg_df["total_units"].sum()) if not reg_df.empty else 0
        total_txns = int(reg_df["transaction_count"].sum()) if not reg_df.empty else 0

        k1, k2, k3 = st.columns(3)
        k1.metric("Total Gold Revenue (PHP)", f"₱{total_rev:,.2f}")
        k2.metric("Total Units Sold", f"{total_units:,}")
        k3.metric("Clean Transactions", f"{total_txns:,}")

        st.markdown("#### Daily Revenue by FMCG Category")
        if not cat_df.empty:
            fig_cat = px.area(
                cat_df,
                x="sale_date",
                y="total_revenue_php",
                color="category",
                color_discrete_sequence=PALETTE,
                labels={"sale_date": "Date", "total_revenue_php": "Revenue (PHP)", "category": "Category"},
            )
            fig_cat.update_layout(height=340, margin=dict(l=10, r=10, t=10, b=10))
            st.plotly_chart(fig_cat, width="stretch")

        b_left, b_right = st.columns(2)
        with b_left:
            st.markdown("#### Revenue by Philippine Region & Channel")
            if not reg_df.empty:
                fig_reg = px.bar(
                    reg_df,
                    x="region",
                    y="total_revenue_php",
                    color="channel",
                    barmode="group",
                    color_discrete_sequence=[PRIMARY, SECONDARY, WARNING],
                    labels={"region": "Region", "total_revenue_php": "Revenue (PHP)", "channel": "Channel"},
                )
                fig_reg.update_layout(height=350, margin=dict(l=10, r=10, t=10, b=10))
                st.plotly_chart(fig_reg, width="stretch")

        with b_right:
            st.markdown("#### Top 10 SKUs by Revenue (PHP)")
            if not top_df.empty:
                top_plot = top_df.sort_values("total_revenue_php", ascending=True)
                fig_top = px.bar(
                    top_plot,
                    x="total_revenue_php",
                    y="product_name",
                    orientation="h",
                    color="category",
                    color_discrete_sequence=PALETTE,
                    hover_data=["sku", "brand", "total_units", "avg_selling_price_php"],
                    labels={"total_revenue_php": "Revenue (PHP)", "product_name": ""},
                )
                fig_top.update_layout(height=350, margin=dict(l=10, r=10, t=10, b=10))
                st.plotly_chart(fig_top, width="stretch")


if __name__ == "__main__":
    main()
