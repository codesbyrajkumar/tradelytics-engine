import csv
import sys
from collections import defaultdict
from pathlib import Path

try:
    import matplotlib.pyplot as plt
except ImportError:
    print("matplotlib is required for chart generation. Install with: pip install matplotlib")
    sys.exit(1)


def load_aggregated(csv_path: Path):
    grouped = defaultdict(list)
    order = []
    with csv_path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            key = (row["scenario"], row["queue_type"], row["mode"])
            if key not in grouped:
                order.append(key)
            grouped[key].append(row)

    summary = {}
    for key in order:
        rows = grouped[key]
        count = len(rows)
        summary[key] = {
            "throughput_mps": sum(float(r["messages_per_sec"]) for r in rows) / count,
            "queue_p50_ns": sum(float(r["queue_p50_ns"]) for r in rows) / count,
            "queue_p99_ns": sum(float(r["queue_p99_ns"]) for r in rows) / count,
            "e2e_p50_ns": sum(float(r["e2e_p50_ns"]) for r in rows) / count,
            "e2e_p99_ns": sum(float(r["e2e_p99_ns"]) for r in rows) / count,
            "e2e_p999_ns": sum(float(r["e2e_p999_ns"]) for r in rows) / count,
        }
    return summary


def plot_throughput(summary, output_path: Path):
    scenarios = []
    for scenario, _, mode in summary.keys():
        if mode == "Throughput" and scenario not in scenarios:
            scenarios.append(scenario)

    if not scenarios:
        return

    spsc_vals = [
        summary.get((s, "SpscRingBuffer", "Throughput"), {}).get("throughput_mps", 0.0) / 1e6
        for s in scenarios
    ]
    mutex_vals = [
        summary.get((s, "MutexRingBuffer", "Throughput"), {}).get("throughput_mps", 0.0) / 1e6
        for s in scenarios
    ]

    x = list(range(len(scenarios)))
    width = 0.36

    fig, ax = plt.subplots(figsize=(12, 5.5))
    ax.bar([i - width / 2 for i in x], spsc_vals, width, label="SpscRingBuffer (Lock-Free)")
    ax.bar([i + width / 2 for i in x], mutex_vals, width, label="MutexRingBuffer (Baseline)")

    ax.set_ylabel("Throughput (Million messages / sec)")
    ax.set_title("tradelytics-engine: Lock-Free SPSC vs. Mutex Throughput")
    ax.set_xticks(x)
    ax.set_xticklabels(scenarios, rotation=25, ha="right")
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)

    fig.tight_layout()
    fig.savefig(output_path, dpi=150)
    plt.close(fig)


def plot_latency(summary, output_path: Path):
    scenarios = []
    for scenario, _, mode in summary.keys():
        if mode == "Latency" and scenario not in scenarios:
            scenarios.append(scenario)

    if not scenarios:
        return

    metrics = ["queue_p50_ns", "queue_p99_ns", "e2e_p50_ns", "e2e_p99_ns", "e2e_p999_ns"]
    labels = ["Queue p50", "Queue p99", "E2E p50", "E2E p99", "E2E p99.9"]
    target_scenario = scenarios[-1]

    spsc = summary.get((target_scenario, "SpscRingBuffer", "Latency"), {})
    mutex = summary.get((target_scenario, "MutexRingBuffer", "Latency"), {})

    spsc_vals = [max(spsc.get(m, 0.0), 1.0) for m in metrics]
    mutex_vals = [max(mutex.get(m, 0.0), 1.0) for m in metrics]

    x = list(range(len(metrics)))
    width = 0.36

    fig, ax = plt.subplots(figsize=(10, 5.0))
    ax.bar([i - width / 2 for i in x], spsc_vals, width, label="SpscRingBuffer (Lock-Free)")
    ax.bar([i + width / 2 for i in x], mutex_vals, width, label="MutexRingBuffer (Baseline)")

    ax.set_yscale("log")
    ax.set_ylabel("Latency (ns, log scale)")
    ax.set_title(f"tradelytics-engine: Latency Percentiles ({target_scenario})")
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.legend()
    ax.grid(axis="y", linestyle="--", alpha=0.4)

    fig.tight_layout()
    fig.savefig(output_path, dpi=150)
    plt.close(fig)


def main():
    csv_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("reports/benchmark_results.csv")
    out_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else Path("reports")

    if not csv_path.exists():
        print(f"CSV file not found: {csv_path}")
        sys.exit(1)

    out_dir.mkdir(parents=True, exist_ok=True)
    summary = load_aggregated(csv_path)
    plot_throughput(summary, out_dir / "throughput_comparison.png")
    plot_latency(summary, out_dir / "latency_comparison.png")
    print(f"Charts written to {out_dir}/throughput_comparison.png and {out_dir}/latency_comparison.png")


if __name__ == "__main__":
    main()