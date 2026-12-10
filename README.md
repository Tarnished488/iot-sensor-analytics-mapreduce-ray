# IoT Sensor Analytics with MapReduce and Ray

Batch analytics over a smart-campus IoT event log stored in Amazon S3: three Hadoop Streaming MapReduce jobs plus a Ray job that flags anomalous devices in parallel. Group mini-project for a big-data / cloud module.

## Jobs and outputs

| Job | Engine | Code | Output |
|---|---|---|---|
| Event count per sensor type | Hadoop Streaming | `src/mapreduce/mapper1.py`, `reducer1.py` | `outputs/Task1_CountBySensorType.csv` |
| Warning/error count per building | Hadoop Streaming | `mapper2.py`, `reducer2.py` | `outputs/Task2_BuildingFailureStats.csv` |
| Top 10 most active devices | Hadoop Streaming | `mapper3.py`, `reducer3.py` | `outputs/Task3_Top10ActiveDevices.csv` |
| Abnormal devices (low battery, repeated errors, high temperature) | Ray (`@ray.remote` over 4 chunks) | `src/anomaly_detection/ray_abnormal_detection.py` | `outputs/abnormal_devices.csv` |

## Run

MapReduce (Hadoop Streaming, e.g. on EMR or `docker-hadoop`):

```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar   -files src/mapreduce/mapper1.py,src/mapreduce/reducer1.py   -mapper mapper1.py -reducer reducer1.py   -input s3://<bucket>/dataset.csv -output s3://<bucket>/output1
```

Local test of a job without Hadoop:

```bash
cat dataset.csv | python src/mapreduce/mapper1.py | sort | python src/mapreduce/reducer1.py
```

Ray anomaly detection (reads the CSV from S3; AWS credentials come from the environment or `~/.aws`):

```bash
pip install ray pandas numpy s3fs
python src/anomaly_detection/ray_abnormal_detection.py
```

## Team Division

| Team Member | Main Tasks | Technical Implementation |
| --- | --- | --- |
| Qingyuan You | S3 storage management and core MapReduce implementation for Output1 & Output2 | Create an Amazon S3 bucket and upload the dataset; use Amazon EMR or Hadoop Docker to implement the first two MapReduce tasks: sensor event count and building warning/error statistics. |
| Muhan Cai | Ray framework deployment and Task3 anomaly detection logic | Set up a Ray environment on AWS EC2 (single-node or simple cluster); write a parallel program using `@ray.remote` to detect anomalous devices (low battery, repeated errors, high temperature); ensure final anomaly list is merged through Ray's distributed execution. |
| Jintong Liu | MapReduce sorting for Output3 and performance comparison analysis | Implement the third MapReduce task: Top 10 most active devices (involving complex sorting/multi-stage processing); assist members A/B with system integration to ensure smooth AWS operation. |