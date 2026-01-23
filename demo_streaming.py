#!/usr/bin/env python3
"""
NYC Taxi Structured Streaming 데모
Producer와 Consumer를 통합 실행하는 데모 스크립트
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum, avg,
    round as spark_round, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)
import time
import threading
import subprocess

print("="*70)
print("NYC Taxi Structured Streaming 통합 데모")
print("="*70)

# Kafka 설정
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "nyc-taxi-trips"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"

# Producer 실행 함수
def run_producer():
    """백그라운드에서 Producer 실행"""
    print("\n[Producer] 시작 중... (30초간 초당 5건 전송)")
    try:
        subprocess.run(
            ["python", "/app/producer.py", "--rate", "5", "--duration", "30"],
            capture_output=True,
            text=True
        )
        print("\n[Producer] 전송 완료")
    except Exception as e:
        print(f"\n[Producer] 오류: {str(e)}")

# SparkSession 생성
print("\n[Consumer] SparkSession 생성 중...")
spark = SparkSession.builder \
    .appName("NYC-Taxi-Streaming-Demo") \
    .master("local[*]") \
    .config("spark.jars.packages", KAFKA_PACKAGE) \
    .config("spark.sql.shuffle.partitions", 2) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"[Consumer] SparkSession 생성 완료 (Spark 버전: {spark.version})")

# Kafka 메시지 스키마
taxi_schema = StructType([
    StructField("VendorID", LongType(), True),
    StructField("tpep_pickup_datetime", StringType(), True),
    StructField("tpep_dropoff_datetime", StringType(), True),
    StructField("passenger_count", DoubleType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("PULocationID", LongType(), True),
    StructField("DOLocationID", LongType(), True),
    StructField("payment_type", LongType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("event_time", StringType(), True),
])

# Kafka 스트림 읽기
print(f"\n[Consumer] Kafka 연결 중... ({KAFKA_BOOTSTRAP_SERVERS})")
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# JSON 파싱
df_taxi = df_raw \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .select(
        from_json(col("json_str"), taxi_schema).alias("data")
    ) \
    .select("data.*") \
    .withColumn("event_timestamp", to_timestamp(col("event_time")))

print("[Consumer] 스트림 설정 완료")

# 실시간 통계 집계
realtime_stats = df_taxi \
    .withWatermark("event_timestamp", "1 minute") \
    .groupBy(
        window(col("event_timestamp"), "15 seconds")
    ) \
    .agg(
        count("*").alias("trip_count"),
        spark_round(sum("total_amount"), 2).alias("total_revenue"),
        spark_round(avg("fare_amount"), 2).alias("avg_fare"),
        spark_round(avg("trip_distance"), 2).alias("avg_distance")
    )

# 지역별 수요
location_stats = df_taxi \
    .withWatermark("event_timestamp", "1 minute") \
    .groupBy(
        window(col("event_timestamp"), "15 seconds"),
        col("PULocationID")
    ) \
    .agg(
        count("*").alias("pickup_count")
    ) \
    .filter(col("pickup_count") >= 2)  # 2건 이상만 표시

# Producer 스레드 시작 (5초 대기 후)
print("\n[System] 5초 후 Producer 시작...")
time.sleep(5)
producer_thread = threading.Thread(target=run_producer, daemon=True)
producer_thread.start()

# Consumer 스트림 시작
print("\n[Consumer] 실시간 통계 스트림 시작")
print("="*70)

query_stats = realtime_stats.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

query_location = location_stats.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .queryName("location_hotspots") \
    .start()

# 40초 대기 (Producer 30초 + 여유 10초)
print("\n[System] 40초간 실시간 처리 중...")
time.sleep(40)

# 스트림 중지
print("\n[Consumer] 스트림 중지 중...")
query_stats.stop()
query_location.stop()

# 결과 요약
print("\n" + "="*70)
print("처리 결과 요약")
print("="*70)

if query_stats.lastProgress:
    stats_progress = query_stats.lastProgress
    print(f"[통계 스트림]")
    print(f"  총 배치: {stats_progress.get('batchId', 0) + 1}개")
    print(f"  처리 레코드: {stats_progress.get('numInputRows', 0)}건")

if query_location.lastProgress:
    loc_progress = query_location.lastProgress
    print(f"\n[지역 스트림]")
    print(f"  총 배치: {loc_progress.get('batchId', 0) + 1}개")
    print(f"  처리 레코드: {loc_progress.get('numInputRows', 0)}건")

print("\n" + "="*70)
print("데모 완료!")
print("="*70)

# 세션 정리
spark.stop()
print("\n✓ SparkSession 종료 완료")
