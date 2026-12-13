
# Big Data Analytics Project

This project uses Docker Compose to run Hadoop HDFS and a PySpark Jupyter
environment for the Weather Events dataset.

## Start the services

Run this from the repository root:

```bash
docker compose up -d
```

Wait for the `namenode` container to start, then create the HDFS project
directories and upload the dataset:

```bash
docker exec -it namenode bash -c "
  hdfs dfs -mkdir -p /bda_project/raw /bda_project/processed /bda_project/stream_in &&
  hdfs dfs -put /data/WeatherEvents_Jan2016-Dec2022.csv /bda_project/raw/ &&
  hdfs dfs -ls -h /bda_project/raw/
"
```

The command creates the `raw`, `processed`, and `stream_in` directories in
HDFS, copies the CSV from the host-mounted `data` directory into `raw`, and
lists the uploaded file.

## Access the services

- JupyterLab: http://localhost:8888 (token: `bda`)
- HDFS NameNode UI: http://localhost:9870
- YARN ResourceManager UI: http://localhost:8088

## Stop the services

```bash
docker compose down
```
