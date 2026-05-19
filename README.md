<p align="center">
  <img src="images/architecture.png" width="80%">
</p>

This project demonstrates a stateless streaming pipeline using:
- Apache Spark
- RustFS (S3)
- Docker
- Python

The pipeline streams IoT temperature data into RustFS object storage and processes it in real time using Spark Structured Streaming.

### Features

- Stateless streaming architecture
- Real-time IoT data simulation
- S3-compatible object storage integration
- Spark Structured Streaming processing

## Architecture
```
+---------------------+
| IoT Data Generator  |
| (Python Producer)   |
+---------------------+
           |
           v
+---------------------+
| RustFS Object Store |
| (S3 Compatible)     |
+---------------------+
           |
           v
+---------------------+
| Spark Structured    |
| Streaming Consumer  |
+---------------------+
           |
           v
+---------------------+
| Real-Time Console   |
| Analytics Output    |
+---------------------+
```
## Setup Requirements
### Project Structure
```
project/
├── data-generator/
│   ├── input/
│   │   └── IOT-temp.csv
│   └── dataframe_to_s3.py
├── spark/
│   └── examples/
│       └── streaming/
│           ├── file_source.py
│           └── storage_conn
├── docker-compose.yaml
└── README.md
```
### Start Containers
```
docker-compose up -d
```
- Open two terminals:
  - First terminal for the data generator
  - Second terminal for Spark streaming
### Configuration
- Open RustFS UI:
    - http://127.0.0.1:9001
- User: `dataops`
- Password: `Ankara06`
- Create a bucket: `datasets`

### Terminal 1
- Create virtual env and install requirements.txt
```bash
cd data-generator
uv init .
uv add -r requirements.txt
source .venv/bin/activate
```
### Terminal 1 --> Producer Service
- Start streaming data to RustFS local object storage
```bash
python dataframe_to_s3.py \
-eu http://localhost:9000 \
-buc datasets \
-k /iot-temp-input/IOT-temp \
-aki dataops \
-sac Ankara06 \
-b 0.5 \
-z 10 \
-r 5 \
-oh true
```
- Producer output:
```text
id,room_id/id,noted_date,temp,out/in,event_time
__export__.temp_log_196134_bd201015,Room Admin,08-12-2018 09:30,29,In,2026-05-19 17:50:51.081713
__export__.temp_log_196131_7bca51bc,Room Admin,08-12-2018 09:30,29,In,2026-05-19 17:50:51.581966
__export__.temp_log_196127_522915e3,Room Admin,08-12-2018 09:29,41,Out,2026-05-19 17:50:52.082148
__export__.temp_log_196128_be0919cf,Room Admin,08-12-2018 09:29,41,Out,2026-05-19 17:50:52.582394
__export__.temp_log_196126_d30b72fb,Room Admin,08-12-2018 09:29,31,In,2026-05-19 17:50:53.082534
__export__.temp_log_196125_b0fa0b41,Room Admin,08-12-2018 09:29,31,In,2026-05-19 17:50:53.582717
__export__.temp_log_196121_01544d45,Room Admin,08-12-2018 09:28,29,In,2026-05-19 17:50:54.082867
__export__.temp_log_196122_f8b80a9f,Room Admin,08-12-2018 09:28,29,In,2026-05-19 17:50:54.583182
__export__.temp_log_196111_6b7a0848,Room Admin,08-12-2018 09:26,29,In,2026-05-19 17:50:55.083379
__export__.temp_log_196112_e134aebd,Room Admin,08-12-2018 09:26,29,In,2026-05-19 17:50:55.583664
```
### Terminal 2 --> Spark Streaming Consumer
- Connect spark container
```bash
docker exec -it spark bash
```
```bash
cd /opt/examples/streaming/
```
- Run this command
```bash
spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.0 file_source.py
```
- Spark Structured Streaming output:
```text
-------------------------------------------
Batch: 0
-------------------------------------------
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
|id                                 |room_id_id|noted_date      |temp|out_in|gentime_time              |noted_date_ts      |event_year|event_month|event_day|
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
|__export__.temp_log_196065_a29349e0|Room Admin|08-12-2018 09:12|29  |In    |2026-05-19 16:35:09.098001|2018-12-08 09:12:00|2018      |12         |7        |
|__export__.temp_log_196063_5facf520|Room Admin|08-12-2018 09:12|29  |In    |2026-05-19 16:35:09.598253|2018-12-08 09:12:00|2018      |12         |7        |
|__export__.temp_log_196056_de074bc3|Room Admin|08-12-2018 09:09|42  |Out   |2026-05-19 16:35:10.098529|2018-12-08 09:09:00|2018      |12         |7        |
|__export__.temp_log_196055_c4b4dac1|Room Admin|08-12-2018 09:09|42  |Out   |2026-05-19 16:35:10.598725|2018-12-08 09:09:00|2018      |12         |7        |
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
only showing top 4 rows

-------------------------------------------
Batch: 1
-------------------------------------------
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
|id                                 |room_id_id|noted_date      |temp|out_in|gentime_time              |noted_date_ts      |event_year|event_month|event_day|
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
|__export__.temp_log_196134_bd201015|Room Admin|08-12-2018 09:30|29  |In    |2026-05-19 17:50:51.081713|2018-12-08 09:30:00|2018      |12         |7        |
|__export__.temp_log_196131_7bca51bc|Room Admin|08-12-2018 09:30|29  |In    |2026-05-19 17:50:51.581966|2018-12-08 09:30:00|2018      |12         |7        |
|__export__.temp_log_196127_522915e3|Room Admin|08-12-2018 09:29|41  |Out   |2026-05-19 17:50:52.082148|2018-12-08 09:29:00|2018      |12         |7        |
|__export__.temp_log_196128_be0919cf|Room Admin|08-12-2018 09:29|41  |Out   |2026-05-19 17:50:52.582394|2018-12-08 09:29:00|2018      |12         |7        |
+-----------------------------------+----------+----------------+----+------+--------------------------+-------------------+----------+-----------+---------+
only showing top 4 rows
```
## What I Learned

- Spark Structured Streaming
- Stateless streaming architecture
- S3-compatible object storage integration
- Docker container orchestration
- Real-time event processing
- Streaming ingestion pipelines

