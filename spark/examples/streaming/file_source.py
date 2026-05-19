from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
import configparser

config = configparser.RawConfigParser()
config.read('/opt/examples/streaming/storage_conn')
accessKeyId = config.get('Rustfs', 'accessKeyId')
secretAccessKey = config.get('Rustfs', 'secretAccessKey')
bucket_name = config.get('Rustfs', 'bucket_name')

stream_source_csv_directory = "/iot-temp-input"
stream_sink_directory = "/iot-stream-output"

spark = (SparkSession.builder
        .appName("File Source CSV")
        .config("spark.hadoop.fs.s3a.access.key", accessKeyId)
        .config("spark.hadoop.fs.s3a.secret.key", secretAccessKey)
        .config("spark.hadoop.fs.s3a.path.style.access", True)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", "http://rustfs:9000")
        .getOrCreate()
        )

spark.sparkContext.setLogLevel('ERROR')

schema = StructType([
        StructField("id", StringType(), True),
        StructField("room_id/id", StringType(), True),
        StructField("noted_date", StringType(), True),
        StructField("temp", IntegerType(), True),
        StructField("out/in", StringType(), True),
        StructField("event_time", StringType(), True)
        ])

df = (
        spark.readStream
        .format("csv")
        .schema(schema)
        .option("header", "true")
        .load(f"s3a://{bucket_name}{stream_source_csv_directory}")
        )

df = (
        df.withColumnRenamed("room_id/id", "room_id_id")
        .withColumnRenamed("out/in", "out_in")
        .withColumnRenamed("event_time", "gentime_time")
        .withColumn("noted_date_ts", F.to_timestamp(F.col("noted_date"), "dd-MM-yyyy HH:mm" ))
        .withColumn("event_year", F.year("noted_date_ts"))
        .withColumn("event_month", F.month("noted_date_ts"))
        .withColumn("event_day", F.dayofweek("noted_date_ts"))
        )

checkpointDir = f"s3a://{bucket_name}/checkpoint/file_source"

# The processed data logs can be viewed in the console.
query = (
        df.writeStream
        .format("console")
        .outputMode("append")
        .trigger(processingTime="5 seconds")
        .option("numRows",4)
        .option("truncate",False)
        .option("checkpointLocation", checkpointDir)
        .start()
        )

# The processed data logs can send to object storage (rustfs)
"""
query2 = (
df.writeStream
.format("csv")
.outputMode("append")
.trigger(processingTime="5 seconds")
.option("checkpointLocation", checkpointDir)
.start(f"s3a://{bucket_name}/{stream_sink_directory}/IoTout_")
)
"""
query.awaitTermination()
