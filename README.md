# Big Data Analytics: U.S. Weather Events

A Hadoop and PySpark project for preparing and exploring U.S. weather-event
data, comparing processing approaches, and experimenting with MLlib severity
classification.

## Project workflow

| Step | What it does |
|---|---|
| Data preparation | Cleans the source CSV and writes Snappy Parquet to HDFS |
| Exploratory analysis | Summarizes event type, severity, duration, and location |
| Performance comparison | Benchmarks Pandas, Hadoop MapReduce, Spark RDDs, and Spark DataFrames |
| Advanced analytics | Trains Logistic Regression and Random Forest models with MLlib |

## Requirements

- Docker Desktop with Docker Compose
- Python, Java, and Docker on the host for the Phase 3 benchmark
- The Kaggle dataset described below

## 1. Download the dataset

Download **US Weather Events (2016-2022)** from
[Kaggle](https://www.kaggle.com/datasets/sobhanmoosavi/us-weather-events), then
extract `WeatherEvents_Jan2016-Dec2022.csv` into the repository's `data`
folder:

```text
data/WeatherEvents_Jan2016-Dec2022.csv
```

Docker Compose mounts `data` into the NameNode container at `/data`.

## 2. Start the services

Run from the repository root:

```powershell
docker compose up -d
docker compose ps
```

| Service | URL | Access |
|---|---|---|
| JupyterLab | [http://localhost:8888](http://localhost:8888) | Token: `bda` |
| HDFS NameNode UI | [http://localhost:9870](http://localhost:9870) | - |
| YARN ResourceManager UI | [http://localhost:8088](http://localhost:8088) | - |

## 3. Copy the CSV into HDFS

Run these commands to create the project folders, upload the CSV, and verify
the upload:

```powershell
docker exec namenode hdfs dfs -mkdir -p /bda_project/raw /bda_project/processed /bda_project/stream_in
docker exec namenode hdfs dfs -put -f /data/WeatherEvents_Jan2016-Dec2022.csv /bda_project/raw/
docker exec namenode hdfs dfs -ls -h /bda_project/raw/
```

The `-f` option replaces an existing HDFS copy if the setup is repeated.

## 4. Run Phase 1

Open JupyterLab and run the data-preparation notebook before the EDA notebook:

1. [`phase2_Data Processing.ipynb`](notebooks/phase2_Data%20Processing.ipynb) -
   cleans the source and writes the Parquet dataset to
   `/bda_project/processed/weather_clean` in HDFS.
2. [`phase2_EDA.ipynb`](notebooks/phase2_EDA.ipynb) - explores the cleaned
   records and creates the EDA visualizations.

## 5. Run the Phase 3 benchmark

From the repository root, run:

```powershell
python notebooks\run_phase3_benchmark.py
```

The benchmark compares Pandas, Hadoop Streaming MapReduce, PySpark RDDs, and
PySpark DataFrames on 100,000 rows, 1,000,000 rows, and the full dataset. It
writes `notebooks/phase3_benchmark_results.json` and
`notebooks/phase3_benchmark_timing.png`.

The host needs Python with Pandas, PySpark, and Matplotlib, plus Java and
Docker. Hadoop uses `LocalJobRunner` in a temporary container and Spark runs
locally, so the results compare methods on one host rather than on a
multi-node HDFS/YARN cluster.

## 6. Optional: Phase 4 and final report

After Phase 1 has written the Parquet data to HDFS, you can run
[`phase4_advanced_analytics.ipynb`](notebooks/phase4_advanced_analytics.ipynb).
It compares Logistic Regression and Random Forest on a stratified sample.

The final project report is
[`BDA_Final_Project_Report.ipynb`](notebooks/BDA_Final_Project_Report.ipynb).
It brings together the Phase 1 findings, benchmark results, and existing
Phase 4 model results.

## Visual assets

- [Project architecture diagram](media/Project_arch.png)
- [Phase 3 benchmark timing chart](media/phase3_benchmark_timing.png)
- EDA charts are available in the EDA notebook.

![Project architecture](media/Project_arch.png)

The Jupyter service mounts `media` read-only. If it was already running before
the mount was added, apply the change by recreating only Jupyter:

```powershell
docker compose up -d --force-recreate jupyter
```

## Stop the services

```powershell
docker compose down
```
