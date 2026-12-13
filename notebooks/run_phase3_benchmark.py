#!/usr/bin/env python3
"""Benchmark weather-event type counts across Pandas, Hadoop, and Spark."""

from __future__ import annotations

import csv
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[1]
DATA_PATH = ROOT / "data" / "WeatherEvents_Jan2016-Dec2022.csv"
MAPREDUCE_PATH = ROOT / "mapreduce"
RESULTS_PATH = Path(__file__).with_name("phase3_benchmark_results.json")
HADOOP_IMAGE = "apache/hadoop:3.3.6"
SAMPLE_SIZES = (100_000, 1_000_000)
FULL_DATASET_ROWS = 8_627_181


def create_prefix_sample(source: Path, destination: Path, rows: int) -> None:
    with source.open("r", encoding="utf-8", newline="") as input_file:
        reader = csv.reader(input_file)
        header = next(reader)
        with destination.open("w", encoding="utf-8", newline="") as output_file:
            writer = csv.writer(output_file, lineterminator="\n")
            writer.writerow(header)
            writer.writerows(row for _, row in zip(range(rows), reader))


def normalize_counts(counts: dict[str, int]) -> dict[str, int]:
    return dict(sorted((str(key), int(value)) for key, value in counts.items()))


def pandas_count(path: Path) -> dict[str, int]:
    import pandas as pd

    values = pd.read_csv(path, usecols=["Type"], dtype={"Type": "string"})["Type"]
    values = values.str.strip().replace("", pd.NA).dropna()
    return normalize_counts(values.value_counts().to_dict())


def dataframe_count(spark, uri: str) -> dict[str, int]:
    from pyspark.sql import functions as F

    rows = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(uri)
        .select(F.trim(F.col("Type")).alias("Type"))
        .where(F.col("Type").isNotNull() & (F.col("Type") != ""))
        .groupBy("Type")
        .count()
        .collect()
    )
    return normalize_counts({row["Type"]: row["count"] for row in rows})


def rdd_count(spark, uri: str) -> dict[str, int]:
    import csv as csv_module

    def extract_type(line: str) -> str | None:
        row = next(csv_module.reader([line]))
        if not row or row[0] == "EventId" or len(row) < 2:
            return None
        value = row[1].strip()
        return value or None

    counts = (
        spark.sparkContext.textFile(uri)
        .map(extract_type)
        .filter(lambda value: value is not None)
        .map(lambda value: (value, 1))
        .reduceByKey(lambda left, right: left + right)
        .collect()
    )
    return normalize_counts(dict(counts))


def start_hadoop_container(sample_directory: Path) -> str:
    name = f"bda-phase3-benchmark-{uuid.uuid4().hex[:10]}"
    command = [
        "docker",
        "run",
        "--detach",
        "--name",
        name,
        "--volume",
        f"{ROOT / 'data'}:/dataset:ro",
        "--volume",
        f"{sample_directory}:/samples:ro",
        "--volume",
        f"{MAPREDUCE_PATH}:/mapreduce:ro",
        "--entrypoint",
        "bash",
        HADOOP_IMAGE,
        "-lc",
        "sleep infinity",
    ]
    subprocess.run(command, check=True, capture_output=True, text=True)
    return name


def hadoop_count(container: str, input_path: str, run_id: str) -> dict[str, int]:
    output_path = f"/tmp/bda-phase3-{run_id}"
    job = (
        "hadoop jar /opt/hadoop/share/hadoop/tools/lib/"
        "hadoop-streaming-3.3.6.jar "
        "-D mapreduce.framework.name=local "
        "-D fs.defaultFS=file:/// "
        "-D mapreduce.job.reduces=1 "
        "-files /mapreduce/mapper.py,/mapreduce/reducer.py "
        f"-input {input_path} -output {output_path} "
        '-mapper "python mapper.py" '
        '-combiner "python reducer.py" '
        f'-reducer "python reducer.py" && cat {output_path}/part-00000'
    )
    completed = subprocess.run(
        ["docker", "exec", container, "bash", "-lc", job],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode:
        raise RuntimeError(
            "Hadoop Streaming job failed:\n"
            f"{completed.stderr[-6000:]}\n{completed.stdout[-1000:]}"
        )

    counts: dict[str, int] = {}
    for line in completed.stdout.splitlines():
        if "\t" not in line:
            continue
        weather_type, raw_count = line.rsplit("\t", 1)
        if raw_count.isdigit():
            counts[weather_type] = int(raw_count)
    return normalize_counts(counts)


def save_timing_chart(
    benchmark_results: list[dict[str, object]], destination: Path
) -> None:
    import matplotlib.pyplot as plt

    row_sizes = [int(size["rows"]) for size in benchmark_results]
    fig, ax = plt.subplots(figsize=(9, 5))
    for implementation in benchmark_results[0]["implementations"]:
        method = implementation["name"]
        times = [
            next(
                item["median_seconds"]
                for item in size["implementations"]
                if item["name"] == method
            )
            for size in benchmark_results
        ]
        ax.plot(row_sizes, times, marker="o", linewidth=2, label=method)

    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(row_sizes, [f"{rows:,}" for rows in row_sizes])
    ax.set_xlabel("Input rows (log scale)")
    ax.set_ylabel("Median elapsed seconds (log scale)")
    ax.set_title("Weather event type count: execution time by input size")
    ax.grid(True, which="both", linestyle=":", alpha=0.5)
    ax.legend()
    fig.tight_layout()
    fig.savefig(destination, dpi=160)
    plt.close(fig)


def run_timed(
    method: Callable[[], dict[str, int]],
) -> tuple[float, dict[str, int]]:
    started = time.perf_counter()
    counts = method()
    return time.perf_counter() - started, counts


def main() -> None:
    if not DATA_PATH.is_file():
        raise FileNotFoundError(f"Dataset not found: {DATA_PATH}")
    if not (MAPREDUCE_PATH / "mapper.py").is_file() or not (
        MAPREDUCE_PATH / "reducer.py"
    ).is_file():
        raise FileNotFoundError("Expected mapreduce/mapper.py and reducer.py")

    import pandas as pd
    import matplotlib
    import pyspark
    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    results: dict[str, object] = {
        "dataset": {
            "filename": DATA_PATH.name,
            "bytes": DATA_PATH.stat().st_size,
            "sizes": [],
        },
        "environment": {
            "python": sys.version.split()[0],
            "pandas": pd.__version__,
            "matplotlib": matplotlib.__version__,
            "pyspark": pyspark.__version__,
            "hadoop_image": HADOOP_IMAGE,
        },
        "methodology": {
            "task": "Count non-empty weather events by Type.",
            "sample_strategy": "Exact logical CSV prefixes; full original file for the largest size.",
            "repetitions": "One unmeasured 100,000-row warm-up per method; two measured runs per size with rotated method order.",
            "timing": (
                "Wall-clock input read, parse, aggregate, and result collection. "
                "Spark session and Docker container startup are excluded."
            ),
            "hadoop_mode": (
                "Hadoop Streaming LocalJobRunner in one isolated container; "
                "not a distributed HDFS/YARN benchmark."
            ),
        },
    }

    sample_dir = Path(tempfile.mkdtemp(prefix="bda-phase3-samples-"))
    container: str | None = None
    spark = None
    try:
        sample_paths = {
            rows: sample_dir / f"weather-events-{rows}.csv" for rows in SAMPLE_SIZES
        }
        for rows, sample_path in sample_paths.items():
            create_prefix_sample(DATA_PATH, sample_path, rows)

        datasets = [
            {
                "rows": rows,
                "path": sample_paths[rows],
                "container_path": f"/samples/{sample_paths[rows].name}",
                "repetitions": 2,
            }
            for rows in SAMPLE_SIZES
        ]
        datasets.append(
            {
                "rows": FULL_DATASET_ROWS,
                "path": DATA_PATH,
                "container_path": f"/dataset/{DATA_PATH.name}",
                "repetitions": 2,
            }
        )

        container = start_hadoop_container(sample_dir)
        spark = (
            SparkSession.builder.master("local[*]")
            .appName("WeatherEventsPerformanceComparison")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

        warmup_path = sample_paths[SAMPLE_SIZES[0]]
        warmup_uri = str(warmup_path.resolve())
        warmup_expected = pandas_count(warmup_path)
        warmup_methods = [
            ("Pandas", lambda: pandas_count(warmup_path)),
            (
                "Hadoop MapReduce",
                lambda: hadoop_count(
                    container,
                    f"/samples/{warmup_path.name}",
                    uuid.uuid4().hex[:10],
                ),
            ),
            ("PySpark RDD", lambda: rdd_count(spark, warmup_uri)),
            ("PySpark DataFrame", lambda: dataframe_count(spark, warmup_uri)),
        ]
        for name, method in warmup_methods:
            _, counts = run_timed(method)
            if counts != warmup_expected:
                raise AssertionError(
                    f"{name} warm-up does not match the Pandas result: "
                    f"{counts} != {warmup_expected}"
                )
        print("Warm-up complete; warm-up times are excluded from the results.")

        benchmark_results = []
        for dataset in datasets:
            rows = int(dataset["rows"])
            path = Path(dataset["path"])
            uri = str(path.resolve())
            repetitions = int(dataset["repetitions"])
            expected_counts: dict[str, int] | None = None
            implementations = []
            print(f"\nBenchmarking {rows:,} rows ({path.stat().st_size:,} bytes)")

            methods: list[tuple[str, Callable[[], dict[str, int]]]] = [
                ("Pandas", lambda path=path: pandas_count(path)),
                ("Hadoop MapReduce", lambda dataset=dataset: hadoop_count(
                    container, str(dataset["container_path"]), uuid.uuid4().hex[:10]
                )),
                ("PySpark RDD", lambda uri=uri: rdd_count(spark, uri)),
                ("PySpark DataFrame", lambda uri=uri: dataframe_count(spark, uri)),
            ]
            durations = {name: [] for name, _ in methods}
            observed_counts_by_method: dict[str, dict[str, int]] = {}
            for run_number in range(repetitions):
                offset = run_number % len(methods)
                ordered_methods = methods[offset:] + methods[:offset]
                for name, method in ordered_methods:
                    duration, counts = run_timed(method)
                    prior_counts = observed_counts_by_method.get(name)
                    if prior_counts is not None and counts != prior_counts:
                        raise AssertionError(f"{name} returned inconsistent results")
                    observed_counts_by_method[name] = counts
                    if expected_counts is None and name == "Pandas":
                        expected_counts = counts
                    if expected_counts is not None and counts != expected_counts:
                        raise AssertionError(
                            f"{name} does not match the Pandas result for "
                            f"{rows:,} rows: {counts} != {expected_counts}"
                        )
                    durations[name].append(duration)
                    print(
                        f"  {name} run {run_number + 1}/{repetitions}: "
                        f"{duration:.3f}s"
                    )

            for name, _ in methods:
                implementations.append(
                    {
                        "name": name,
                        "median_seconds": round(statistics.median(durations[name]), 6),
                        "run_seconds": [round(value, 6) for value in durations[name]],
                        "correct": observed_counts_by_method[name] == expected_counts,
                        "counts": observed_counts_by_method[name],
                    }
                )

            benchmark_results.append(
                {
                    "rows": rows,
                    "input_bytes": path.stat().st_size,
                    "implementations": implementations,
                }
            )
        results["dataset"]["sizes"] = benchmark_results
        RESULTS_PATH.write_text(
            json.dumps(results, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        chart_path = RESULTS_PATH.with_name("phase3_benchmark_timing.png")
        save_timing_chart(benchmark_results, chart_path)
    finally:
        if spark is not None:
            spark.stop()
        if container is not None:
            subprocess.run(
                ["docker", "rm", "--force", container],
                check=False,
                capture_output=True,
                text=True,
            )
        shutil.rmtree(sample_dir, ignore_errors=True)

    print(f"\nResults saved to {RESULTS_PATH}")
    print(f"Timing chart saved to {chart_path}")


if __name__ == "__main__":
    main()
