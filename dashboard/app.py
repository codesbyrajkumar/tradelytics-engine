from pathlib import Path
import re
import subprocess
from typing import Optional, Tuple

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CSV_PATH = REPO_ROOT / "reports" / "benchmark_results.csv"
DEFAULT_BINARY_PATH = REPO_ROOT / "build" / "tradelytics-engine"

st.set_page_config(
    page_title="tradelytics-engine | Lock-Free Market Data Dashboard",
    page_icon="⚡",
    layout="wide",
)


def load_benchmark_csv(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None
    df = pd.read_csv(path)
    return df if not df.empty else None


def aggregate_benchmarks(df: pd.DataFrame) -> pd.DataFrame:
    return (
        df.groupby(["scenario", "queue_type", "mode", "regime"], as_index=False)
        .agg(
            messages_generated=("messages_generated", "first"),
            queue_capacity=("queue_capacity", "first"),
            mean_throughput=("messages_per_sec", "mean"),
            max_throughput=("messages_per_sec", "max"),
            mean_elapsed_ms=("elapsed_ns", lambda s: s.mean() / 1e6),
            peak_utilization_pct=("peak_utilization_pct", "mean"),
            total_dropped=("messages_dropped", "sum"),
            total_retries=("producer_retries", "sum"),
            queue_p50_ns=("queue_p50_ns", "mean"),
            queue_p90_ns=("queue_p90_ns", "mean"),
            queue_p95_ns=("queue_p95_ns", "mean"),
            queue_p99_ns=("queue_p99_ns", "mean"),
            queue_p999_ns=("queue_p999_ns", "mean"),
            e2e_p50_ns=("e2e_p50_ns", "mean"),
            e2e_p90_ns=("e2e_p90_ns", "mean"),
            e2e_p95_ns=("e2e_p95_ns", "mean"),
            e2e_p99_ns=("e2e_p99_ns", "mean"),
            e2e_p999_ns=("e2e_p999_ns", "mean"),
        )
    )


def compute_speedup_table(agg: pd.DataFrame) -> pd.DataFrame:
    pivot = agg.pivot_table(
        index=["scenario", "mode", "regime", "queue_capacity"],
        columns="queue_type",
        values="mean_throughput",
        aggfunc="mean",
    ).reset_index()

    if "SpscRingBuffer" in pivot.columns and "MutexRingBuffer" in pivot.columns:
        pivot["speedup_x"] = pivot["SpscRingBuffer"] / pivot["MutexRingBuffer"].replace(0, pd.NA)
    else:
        pivot["speedup_x"] = pd.NA
    return pivot


def parse_analytics_from_stdout(stdout: str) -> pd.DataFrame:
    rows = []
    pattern = re.compile(
        r"^\s*(\d+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+([\d.]+)\s+(-?[\d.]+)\s+(\d+)\s+(\d+)\s*$"
    )
    for line in stdout.splitlines():
        match = pattern.match(line)
        if match:
            rows.append(
                {
                    "Instrument": int(match.group(1)),
                    "Best Bid": float(match.group(2)),
                    "Best Ask": float(match.group(3)),
                    "Spread": float(match.group(4)),
                    "Midprice": float(match.group(5)),
                    "Microprice": float(match.group(6)),
                    "VWAP": float(match.group(7)),
                    "OBI": float(match.group(8)),
                    "Trades": int(match.group(9)),
                    "Volume": int(match.group(10)),
                }
            )
    return pd.DataFrame(rows)


def run_engine_cli(args: list[str]) -> Tuple[int, str, str]:
    proc = subprocess.run(
        [str(DEFAULT_BINARY_PATH), *args],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.returncode, proc.stdout, proc.stderr


st.title("⚡ tradelytics-engine — Lock-Free Market Data Engine")
st.caption(
    "C++20 Low-Latency SPSC Ring Buffer vs. Mutex Baseline | Binary Wire Protocol | Microstructure Analytics"
)

with st.sidebar:
    st.header("Data Source")
    uploaded_file = st.file_uploader("Upload Benchmark CSV (optional)", type=["csv"])
    binary_available = DEFAULT_BINARY_PATH.exists()
    st.markdown(
        f"**Local C++ Engine:** `{'Detected' if binary_available else 'Cloud / Static Mode'}`"
    )

    if binary_available:
        st.divider()
        st.subheader("Refresh Benchmarks")
        bench_scope = st.radio("Suite Scope", ["Quick (50k)", "Full (100k - 10M)"], horizontal=True)
        if st.button("Run C++ Benchmark Suite", width="stretch"):
            flag = "--full" if bench_scope.startswith("Full") else "--quick"
            with st.spinner("Executing C++ benchmark suite..."):
                code, out, err = run_engine_cli(
                    [
                        "--mode",
                        "benchmark",
                        flag,
                        "--csv",
                        str(DEFAULT_CSV_PATH),
                    ]
                )
            if code == 0:
                st.success("Benchmarks completed and CSV updated.")
                st.rerun()
            else:
                st.error(f"Benchmark failed (exit {code}): {err or out}")

REQUIRED_CSV_COLUMNS = {
    "scenario",
    "queue_type",
    "mode",
    "regime",
    "messages_generated",
    "queue_capacity",
    "messages_per_sec",
    "elapsed_ns",
    "peak_utilization_pct",
    "messages_dropped",
    "producer_retries",
    "queue_p50_ns",
    "queue_p90_ns",
    "queue_p95_ns",
    "queue_p99_ns",
    "queue_p999_ns",
    "e2e_p50_ns",
    "e2e_p90_ns",
    "e2e_p95_ns",
    "e2e_p99_ns",
    "e2e_p999_ns",
}

if uploaded_file is not None:
    try:
        candidate_df = pd.read_csv(uploaded_file)
        missing_cols = sorted(REQUIRED_CSV_COLUMNS - set(candidate_df.columns))
        if candidate_df.empty:
            st.error("Uploaded CSV is empty. Showing default benchmark dataset instead.")
            raw_df = load_benchmark_csv(DEFAULT_CSV_PATH)
        elif missing_cols:
            st.error(
                "Uploaded CSV is missing required tradelytics-engine columns: "
                f"`{', '.join(missing_cols)}`. Showing default benchmark dataset instead."
            )
            raw_df = load_benchmark_csv(DEFAULT_CSV_PATH)
        else:
            raw_df = candidate_df
    except Exception as exc:
        st.error(f"Could not parse uploaded CSV ({exc}). Showing default benchmark dataset instead.")
        raw_df = load_benchmark_csv(DEFAULT_CSV_PATH)
else:
    raw_df = load_benchmark_csv(DEFAULT_CSV_PATH)

tab_overview, tab_latency, tab_live, tab_data = st.tabs(
    [
        "Throughput & Speedup",
        "Latency Percentiles",
        "Live Engine & Microstructure",
        "Raw Data & Architecture",
    ]
)

if raw_df is not None:
    agg_df = aggregate_benchmarks(raw_df)
    speedup_df = compute_speedup_table(agg_df)

    spsc_rows = agg_df[agg_df["queue_type"] == "SpscRingBuffer"]
    latency_spsc = spsc_rows[spsc_rows["mode"] == "Latency"]

    peak_spsc_mps = float(spsc_rows["max_throughput"].max()) if not spsc_rows.empty else 0.0
    max_speedup = (
        float(speedup_df["speedup_x"].dropna().max())
        if not speedup_df["speedup_x"].dropna().empty
        else 0.0
    )
    best_q_p50 = (
        float(latency_spsc["queue_p50_ns"].min()) if not latency_spsc.empty else 0.0
    )
    total_dropped = int(spsc_rows["total_dropped"].sum()) if not spsc_rows.empty else 0

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Peak SPSC Throughput", f"{peak_spsc_mps / 1e6:.2f}M msg/s")
    col2.metric("Peak SPSC vs. Mutex Speedup", f"{max_speedup:.2f}x")
    col3.metric(
        "Best Queue Transit p50",
        f"{best_q_p50:.0f} ns" if best_q_p50 > 0 else "N/A",
    )
    col4.metric("SPSC Dropped Messages", f"{total_dropped}")

with tab_overview:
    if raw_df is None:
        st.info(
            "No benchmark CSV found yet. Run `./build/tradelytics-engine --mode benchmark --full` "
            "or upload a CSV from the sidebar."
        )
    else:
        modes = sorted(agg_df["mode"].unique().tolist())
        regimes = sorted(agg_df["regime"].unique().tolist())

        f1, f2 = st.columns(2)
        selected_modes = f1.multiselect("Filter Mode", modes, default=modes)
        selected_regimes = f2.multiselect("Filter Market Regime", regimes, default=regimes)

        filtered = agg_df[
            agg_df["mode"].isin(selected_modes) & agg_df["regime"].isin(selected_regimes)
        ].copy()
        filtered["throughput_m"] = filtered["mean_throughput"] / 1e6

        fig_tp = px.bar(
            filtered,
            x="scenario",
            y="throughput_m",
            color="queue_type",
            barmode="group",
            text_auto=".2f",
            labels={
                "scenario": "Benchmark Scenario",
                "throughput_m": "Mean Throughput (Million msg/s)",
                "queue_type": "Queue Implementation",
            },
            color_discrete_map={
                "SpscRingBuffer": "#00D4AA",
                "MutexRingBuffer": "#FF6B6B",
            },
            title="Lock-Free SPSC vs. Mutex Pipeline Throughput",
        )
        fig_tp.update_layout(xaxis_tickangle=-25, height=460)
        st.plotly_chart(fig_tp, width="stretch")

        valid_speedup = speedup_df[
            speedup_df["mode"].isin(selected_modes)
            & speedup_df["regime"].isin(selected_regimes)
            & speedup_df["speedup_x"].notna()
        ]
        if not valid_speedup.empty:
            fig_sp = px.bar(
                valid_speedup,
                x="scenario",
                y="speedup_x",
                color="regime",
                text_auto=".2f",
                labels={
                    "scenario": "Benchmark Scenario",
                    "speedup_x": "SPSC Speedup Over Mutex (x)",
                    "regime": "Regime",
                },
                title="Throughput Speedup Factor (SPSC / Mutex)",
            )
            fig_sp.add_hline(y=1.0, line_dash="dash", line_color="#8B949E")
            fig_sp.update_layout(xaxis_tickangle=-25, height=380)
            st.plotly_chart(fig_sp, width="stretch")

with tab_latency:
    if raw_df is None:
        st.info("Run the benchmark suite or upload a CSV to inspect latency distributions.")
    else:
        lat_df = agg_df[agg_df["mode"] == "Latency"]
        if lat_df.empty:
            st.warning("The loaded CSV contains no Latency-mode scenarios.")
        else:
            lat_scenarios = sorted(lat_df["scenario"].unique().tolist())
            selected_lat_scenario = st.selectbox("Select Latency Scenario", lat_scenarios)
            use_log = st.toggle("Logarithmic Y-Axis (recommended)", value=True)

            sub = lat_df[lat_df["scenario"] == selected_lat_scenario]
            metric_cols = [
                ("queue_p50_ns", "Queue p50"),
                ("queue_p99_ns", "Queue p99"),
                ("e2e_p50_ns", "E2E p50"),
                ("e2e_p90_ns", "E2E p90"),
                ("e2e_p95_ns", "E2E p95"),
                ("e2e_p99_ns", "E2E p99"),
                ("e2e_p999_ns", "E2E p99.9"),
            ]

            fig_lat = go.Figure()
            color_map = {"SpscRingBuffer": "#00D4AA", "MutexRingBuffer": "#FF6B6B"}

            for _, row in sub.iterrows():
                q_name = row["queue_type"]
                fig_lat.add_trace(
                    go.Bar(
                        name=q_name,
                        x=[label for _, label in metric_cols],
                        y=[max(float(row[col]), 1.0) for col, _ in metric_cols],
                        marker_color=color_map.get(q_name, "#58A6FF"),
                    )
                )

            fig_lat.update_layout(
                barmode="group",
                yaxis_type="log" if use_log else "linear",
                yaxis_title="Latency (ns)",
                xaxis_title="Percentile Metric",
                title=f"Queue Transit & End-to-End Latency — {selected_lat_scenario}",
                height=460,
            )
            st.plotly_chart(fig_lat, width="stretch")

            c_util, c_retry = st.columns(2)
            with c_util:
                st.subheader("Peak Queue Utilization (%)")
                st.dataframe(
                    sub[
                        [
                            "queue_type",
                            "queue_capacity",
                            "peak_utilization_pct",
                            "total_dropped",
                        ]
                    ],
                    width="stretch",
                    hide_index=True,
                )
            with c_retry:
                st.subheader("Producer Backpressure Retries")
                st.dataframe(
                    sub[["queue_type", "mean_elapsed_ms", "total_retries"]],
                    width="stretch",
                    hide_index=True,
                )

with tab_live:
    if not binary_available:
        st.info(
            "Running in hosted/static website mode (local C++ binary `./build/tradelytics-engine` "
            "not present). Clone and build the repository locally to execute live C++20 pipeline runs "
            "from this tab."
        )
        st.code(
            "cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release\n"
            "cmake --build build -j\n"
            "streamlit run dashboard/app.py",
            language="bash",
        )
    else:
        st.subheader("Execute Live C++20 Pipeline Run")
        c1, c2, c3, c4 = st.columns(4)
        queue_choice = c1.selectbox("Queue", ["spsc", "mutex"])
        msg_count = c2.select_slider(
            "Messages",
            options=[50000, 100000, 200000, 250000, 500000, 1000000],
            value=200000,
        )
        cap_choice = c3.selectbox("Ring Capacity", [1024, 4096, 16384, 65536], index=2)
        regime_choice = c4.selectbox("Regime", ["normal", "highvol", "burst"])

        c5, c6, c7 = st.columns(3)
        inst_count = c5.slider("Instruments", min_value=1, max_value=16, value=4)
        seed_val = c6.number_input("Deterministic Seed", min_value=1, max_value=1000000, value=42)
        measure_lat = c7.toggle("Measure Latency Percentiles", value=True)

        if st.button("Run Pipeline", type="primary"):
            cli_args = [
                "--mode",
                "run",
                "--queue",
                queue_choice,
                "--messages",
                str(msg_count),
                "--capacity",
                str(cap_choice),
                "--instruments",
                str(inst_count),
                "--seed",
                str(int(seed_val)),
                "--regime",
                regime_choice,
            ]
            if not measure_lat:
                cli_args.append("--no-latency")

            with st.spinner("Running tradelytics-engine..."):
                code, out, err = run_engine_cli(cli_args)

            if code != 0:
                st.error(f"Execution failed (exit {code}): {err}")
            else:
                analytics_df = parse_analytics_from_stdout(out)
                if not analytics_df.empty:
                    st.subheader("Per-Instrument Microstructure Analytics")
                    st.dataframe(analytics_df, width="stretch", hide_index=True)

                    g1, g2 = st.columns(2)
                    fig_obi = px.bar(
                        analytics_df,
                        x="Instrument",
                        y="OBI",
                        color="OBI",
                        color_continuous_scale=["#FF6B6B", "#8B949E", "#00D4AA"],
                        range_y=[-1.0, 1.0],
                        title="Top-of-Book Order Book Imbalance (OBI)",
                    )
                    g1.plotly_chart(fig_obi, width="stretch")

                    fig_vwap = px.bar(
                        analytics_df,
                        x="Instrument",
                        y=["Midprice", "Microprice", "VWAP"],
                        barmode="group",
                        title="Midprice vs. Microprice vs. VWAP",
                    )
                    g2.plotly_chart(fig_vwap, width="stretch")

                with st.expander("Raw Engine Output", expanded=True):
                    st.code(out, language="text")

with tab_data:
    st.subheader("Engine Pipeline Architecture")
    st.code(
        "SyntheticFeedGenerator -> Binary Encoder (Big-Endian + Slicing-by-8 CRC-32)\n"
        "  -> Producer Thread -> Lock-Free SPSC Ring Buffer (alignas(64), Acquire/Release)\n"
        "  -> Consumer Thread -> Binary Decoder -> SequenceTracker\n"
        "  -> MicrostructureEngine (Spread, Mid, Microprice, VWAP, OBI) -> PerformanceMonitor",
        language="text",
    )

    if raw_df is not None:
        st.subheader("Raw Benchmark Dataset")
        st.dataframe(raw_df, width="stretch", hide_index=True)
        st.download_button(
            "Download Benchmark CSV",
            data=raw_df.to_csv(index=False).encode("utf-8"),
            file_name="tradelytics_benchmark_results.csv",
            mime="text/csv",
        )