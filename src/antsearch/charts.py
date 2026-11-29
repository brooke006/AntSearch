"""
Generate charts comparing completion time, throughput and wasted work from a comma-separated
list of filepaths to logs. The charts are saved in "docs/figures/", or the directory given
with --out, and a file:// URL is printed for each one.
"""

import argparse
import json
import logging
import sys
from pathlib import Path

from antsearch.runlog import read_events
from antsearch.metrics import compute

import matplotlib.pyplot as plt

DEFAULT_OUT = "docs/figures"


def create_charts(runs_to_compare: list[str], out_dir: str | Path = DEFAULT_OUT) -> list[Path]:
    """Save one bar chart per metric in out_dir and return the files written."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    charts = []
    computed_log_data = []
    for current_run in runs_to_compare:
        if current_run.endswith(".jsonl"):
            current_event = read_events(current_run)
            if current_event is not None:
                computed_log_data.append(compute(current_event))
        else:
            print(f"invalid file extension of {current_run}: not a .jsonl file")

    metrics_to_graph = [
        {"metric_type": "completion_seconds", "title": "Scheduler Completion Times", "label": "Completion Time (Seconds)"},
        {"metric_type": "throughput_per_minute", "title": "Scheduler Throughput", "label": "Throughput (Succeeded Tasks Per Minute)"},
        {"metric_type": "wasted_fraction", "title": "Scheduler Wasted Work", "label": "Wasted Work (Percentage of Worker Processing Time)"}]

    colors_for_schedulers = {"first-come": "#F85555", "round-robin": "#F8F855", "random": "#55F855", "greedy": "#55F8F8", "ant": "#5555F8"}

    for current_metric in metrics_to_graph:
        schedulers = []
        colors = []
        values = []
        for computed_log in computed_log_data:
            current_log_scheduler = "\n".join(computed_log["schedulers"]) or "unknown"
            schedulers.append(current_log_scheduler)
            try:
                colors.append(colors_for_schedulers[current_log_scheduler])
            except KeyError:
                colors.append("#AAAAAA")
            values.append(computed_log[current_metric["metric_type"]])

        plt.bar(schedulers, values, color = colors, width = 0.5)
        plt.title(current_metric["title"])
        plt.xlabel("Scheduler")
        plt.ylabel(current_metric["label"])

        chart = out_dir / f"{current_metric['metric_type']}.png"
        plt.savefig(chart, dpi = 300, bbox_inches = "tight")
        plt.clf()
        charts.append(chart)

    return charts


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("chart_logs", nargs="?", type=str, help="comma-separated filepaths to run logs")
    parser.add_argument("--out", default=DEFAULT_OUT, help="directory to save the charts in (default: %(default)s)")
    args = parser.parse_args(argv)

    if args.chart_logs:
        run_file_names = args.chart_logs.split(",")

        if len(run_file_names) > 0:
            try:
                charts = create_charts(run_file_names, args.out)
            except (OSError, json.JSONDecodeError) as exc:
                parser.error(f"can't read run log: {exc}")
            for chart in charts:
                print(chart.resolve().as_uri())
        else:
            print("could not create charts: no files specified")
    else:
        print("could not create charts: no arguments given")
    return 0

if __name__ == "__main__":
    sys.exit(main())