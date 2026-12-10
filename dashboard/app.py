"""DataFlow Engine dashboard (Streamlit).

Reads artifacts written by the CLI/API inside a workspace:

* ``.dataflow/runs/*.json``            pipeline run summaries (status, duration,
                                       throughput, memory, quality reports)
* ``.dataflow/benchmarks/results-*.json`` benchmark reports
* any data file in the workspace       descriptive statistics on demand

Run:  streamlit run dashboard/app.py -- --workspace .
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import plotly.express as px
import polars as pl
import streamlit as st

from dataflow.benchmark.report import load_reports
from dataflow.core.types import FileFormat
from dataflow.exceptions import DataFlowError
from dataflow.io import read_dataset
from dataflow.pipeline import RunStore
from dataflow.profiling import profile_dataset
from dataflow.workspace import Workspace


def parse_workspace() -> Path:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", default=".")
    args, _ = parser.parse_known_args(sys.argv[1:])
    return Path(args.workspace)


def runs_frame(store: RunStore) -> pl.DataFrame:
    rows = [
        {
            "run_id": r.run_id,
            "pipeline": r.pipeline,
            "status": r.status.value,
            "backend": r.backend,
            "started_at": r.started_at,
            "duration_s": r.duration_seconds,
            "rows_read": r.rows_read,
            "rows_written": r.rows_written,
            "throughput_rows_s": r.throughput_rows_per_second,
            "peak_memory_mib": (r.peak_memory_bytes or 0) / 2**20,
            "cpu_s": r.cpu_seconds,
        }
        for r in store.list()
    ]
    return pl.DataFrame(rows) if rows else pl.DataFrame()


def page_pipelines(store: RunStore) -> None:
    st.header("Pipeline runs")
    runs = runs_frame(store)
    if runs.is_empty():
        st.info("No runs yet. Execute `dataflow run <pipeline.yaml>` in this workspace.")
        return
    total = runs.height
    succeeded = runs.filter(pl.col("status") == "success").height
    cols = st.columns(4)
    cols[0].metric("Runs", total)
    cols[1].metric("Success rate", f"{succeeded / total:.0%}")
    cols[2].metric("Median duration (s)", f"{runs['duration_s'].median():.3f}")
    cols[3].metric("Max peak memory (MiB)", f"{runs['peak_memory_mib'].max():.1f}")

    st.dataframe(runs.sort("started_at", descending=True), use_container_width=True)
    ordered = runs.sort("started_at")
    st.plotly_chart(
        px.bar(ordered, x="run_id", y="duration_s", color="status", title="Execution duration (s)"),
        use_container_width=True,
    )
    left, right = st.columns(2)
    left.plotly_chart(
        px.line(
            ordered,
            x="started_at",
            y="throughput_rows_s",
            color="pipeline",
            markers=True,
            title="Throughput (rows read / s)",
        ),
        use_container_width=True,
    )
    right.plotly_chart(
        px.line(
            ordered,
            x="started_at",
            y="peak_memory_mib",
            color="pipeline",
            markers=True,
            title="Peak process memory (MiB)",
        ),
        use_container_width=True,
    )

    run_id = st.selectbox(
        "Inspect run", runs.sort("started_at", descending=True)["run_id"].to_list()
    )
    summary = store.load(run_id) if run_id else None
    if summary is None:
        return
    st.subheader(f"Nodes of {summary.run_id}")
    nodes = pl.DataFrame(
        [
            {
                "node": n.node_id,
                "status": n.status.value,
                "rows": n.rows,
                "duration_s": n.duration_seconds,
                "attempts": n.attempts,
                "error": n.error,
            }
            for n in summary.nodes
        ]
    )
    st.dataframe(nodes, use_container_width=True)
    st.plotly_chart(
        px.bar(
            nodes,
            x="duration_s",
            y="node",
            color="status",
            orientation="h",
            title="Node duration (s)",
        ),
        use_container_width=True,
    )
    if summary.quality:
        st.subheader("Data quality")
        for report in summary.quality:
            s = report["summary"]
            st.markdown(
                f"**{s['dataset']}**: {'passed' if s['passed'] else 'FAILED'} - "
                f"{s['rules_passed']}/{s['rules']} rules, score {s['score']:.0%}"
            )
            st.dataframe(
                pl.DataFrame(report["results"]).select(
                    "rule", "severity", "passed", "failed_rows", "failure_ratio", "message"
                ),
                use_container_width=True,
            )


def page_quality(store: RunStore) -> None:
    st.header("Data quality over time")
    rows = [
        {
            "run_id": r.run_id,
            "started_at": r.started_at,
            "dataset": q["summary"]["dataset"],
            "score": q["summary"]["score"],
            "errors": q["summary"]["errors"],
            "warnings": q["summary"]["warnings"],
        }
        for r in store.list()
        for q in r.quality
    ]
    if not rows:
        st.info("No quality reports recorded yet.")
        return
    frame = pl.DataFrame(rows).sort("started_at")
    st.plotly_chart(
        px.line(
            frame,
            x="started_at",
            y="score",
            color="dataset",
            markers=True,
            title="Quality score (share of rules passed)",
            range_y=[0, 1.05],
        ),
        use_container_width=True,
    )
    st.dataframe(frame.sort("started_at", descending=True), use_container_width=True)


def page_profile(workspace: Workspace) -> None:
    st.header("Descriptive statistics")
    files = []
    for path in sorted(workspace.root.rglob("*")):
        rel = path.relative_to(workspace.root)
        if path.is_file() and not any(p.startswith(".") for p in rel.parts):
            try:
                FileFormat.from_path(path)
            except DataFlowError:
                continue
            files.append(rel.as_posix())
    if not files:
        st.info("No data files found. Run `dataflow generate` first.")
        return
    choice = st.selectbox("Dataset", files[:500])
    if not choice:
        return
    try:
        frame = read_dataset(workspace.resolve(choice))
    except DataFlowError as exc:
        st.error(exc.message)
        return
    profile = profile_dataset(frame, choice)
    cols = st.columns(4)
    cols[0].metric("Rows", f"{profile.row_count:,}")
    cols[1].metric("Columns", profile.column_count)
    cols[2].metric("Duplicate rows", f"{profile.duplicate_rows:,}")
    cols[3].metric("Missing cells", f"{profile.missing_cell_ratio:.2%}")
    st.dataframe(
        pl.DataFrame(
            [
                {
                    "column": c.name,
                    "dtype": c.dtype,
                    "null_ratio": c.null_ratio,
                    "distinct": c.distinct_count,
                    "min": str(c.min),
                    "p50": c.quantiles.get("p50"),
                    "max": str(c.max),
                    "mean": c.mean,
                    "std": c.std,
                }
                for c in profile.columns
            ]
        ),
        use_container_width=True,
    )
    numeric = [c for c in profile.columns if c.histogram]
    if numeric:
        name = st.selectbox("Distribution", [c.name for c in numeric])
        column = profile.column(name)
        hist = pl.DataFrame([b.model_dump() for b in column.histogram]).with_columns(
            ((pl.col("lower") + pl.col("upper")) / 2).alias("bin_center")
        )
        st.plotly_chart(
            px.bar(hist, x="bin_center", y="count", title=f"Histogram of {name}"),
            use_container_width=True,
        )


def page_benchmarks(workspace: Workspace) -> None:
    st.header("Benchmarks")
    reports = load_reports(workspace.root / ".dataflow" / "benchmarks")
    if not reports:
        st.info("No benchmark results. Run `dataflow benchmark --rows 1000000`.")
        return
    report = (
        reports[0]
        if len(reports) == 1
        else next(
            r for r in reports if r.run_id == st.selectbox("Report", [r.run_id for r in reports])
        )
    )
    env = report.environment
    st.caption(
        f"{report.config['rows']:,} rows, {report.config['repeat']} repetitions | Python "
        f"{env.get('python')} | {env.get('platform')} | {env.get('cpu_count')} CPUs"
    )
    frame = pl.DataFrame(
        [r.model_dump(exclude={"measurements"}) for r in report.results if r.status == "ok"]
    )
    if frame.is_empty():
        st.warning("This report has no successful measurements.")
        return
    frame = frame.with_columns((pl.col("peak_memory_bytes") / 2**20).alias("peak_memory_mib"))
    for metric, title in (
        ("median_seconds", "Median execution time (s, lower is better)"),
        ("throughput_rows_per_second", "Throughput (rows/s, higher is better)"),
        ("peak_memory_mib", "Peak memory above baseline (MiB)"),
        ("median_cpu_percent", "CPU utilization (%; >100% = multiple cores)"),
    ):
        st.plotly_chart(
            px.bar(frame, x="task", y=metric, color="engine", barmode="group", title=title),
            use_container_width=True,
        )
    st.dataframe(frame, use_container_width=True)


def main() -> None:
    st.set_page_config(page_title="DataFlow Engine", layout="wide")
    workspace = Workspace(parse_workspace())
    store = RunStore(workspace.root / ".dataflow" / "runs")
    st.sidebar.title("DataFlow Engine")
    st.sidebar.caption(f"Workspace: {workspace.root}")
    page = st.sidebar.radio("View", ["Pipelines", "Data quality", "Statistics", "Benchmarks"])
    if page == "Pipelines":
        page_pipelines(store)
    elif page == "Data quality":
        page_quality(store)
    elif page == "Statistics":
        page_profile(workspace)
    else:
        page_benchmarks(workspace)


main()
