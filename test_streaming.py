#!/usr/bin/env python3
"""
NYC Taxi Structured Streaming 실습 코드 테스트 실행 스크립트
Kafka 연동 및 실시간 스트리밍 처리를 검증합니다.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, sum, avg,
    round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)
import time

print("="*70)
print("NYC Taxi Structured Streaming 실습 테스트")
print("="*70)

# Kafka 설정
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "nyc-taxi-trips"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"

# SparkSession 생성
print("\n[1] SparkSession 생성 중 (Kafka 연동)...")
spark = SparkSession.builder \
    .appName("NYC-Taxi-Streaming-Test") \
    .master("local[*]") \
    .config("spark.jars.packages", KAFKA_PACKAGE) \
    .config("spark.sql.shuffle.partitions", 2) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"✓ SparkSession 생성 완료 (Spark 버전: {spark.version})")

# Kafka 토픽 스키마 정의
print("\n[2] Kafka 메시지 스키마 정의...")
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
print("✓ 스키마 정의 완료")

# Kafka 연결 테스트
print(f"\n[3] Kafka 연결 테스트...")
print(f"   서버: {KAFKA_BOOTSTRAP_SERVERS}")
print(f"   토픽: {KAFKA_TOPIC}")

try:
    # Kafka 스트림 생성
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    print("✓ Kafka 스트림 연결 성공")

    # JSON 파싱
    print("\n[4] JSON 파싱 설정...")
    df_taxi = df_raw \
        .selectExpr("CAST(value AS STRING) as json_str") \
        .select(
            from_json(col("json_str"), taxi_schema).alias("data")
        ) \
        .select("data.*") \
        .withColumn("event_timestamp", to_timestamp(col("event_time")))

    print("✓ JSON 파싱 설정 완료")

    # 실시간 통계 집계
    print("\n[5] 실시간 통계 집계 설정 (30초 윈도우)...")
    realtime_stats = df_taxi \
        .withWatermark("event_timestamp", "1 minute") \
        .groupBy(
            window(col("event_timestamp"), "30 seconds")
        ) \
        .agg(
            count("*").alias("trip_count"),
            spark_round(sum("total_amount"), 2).alias("total_revenue"),
            spark_round(avg("fare_amount"), 2).alias("avg_fare")
        )

    print("✓ 집계 설정 완료")

    # 스트림 시작 (테스트용 - 짧은 시간만 실행)
    print("\n[6] 스트림 시작 (테스트 모드: 20초간 실행)...")
    print("   Producer가 실행 중이면 결과가 출력됩니다.")
    print("   Producer 실행 명령: docker exec python-dev python /app/producer.py --rate 5 --duration 30")

    query = realtime_stats.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("✓ 스트림 시작됨")

    # 20초 대기 (테스트용)
    print("\n   20초간 대기 중...")
    time.sleep(20)

    # 스트림 중지
    print("\n[7] 스트림 중지...")
    query.stop()
    print("✓ 스트림 중지됨")

    # 스트림 상태 확인
    print("\n[8] 최종 상태:")
    if query.lastProgress:
        progress = query.lastProgress
        print(f"   마지막 배치 ID: {progress.get('batchId', 'N/A')}")
        print(f"   처리된 레코드: {progress.get('numInputRows', 0)}건")
    else:
        print("   처리된 배치 없음 (Producer 미실행 또는 데이터 없음)")

except Exception as e:
    print(f"❌ 오류 발생: {str(e)}")
    print("\n해결 방법:")
    print("1. Kafka 컨테이너가 실행 중인지 확인: docker compose ps")
    print("2. 토픽이 생성되었는지 확인")
    print("3. Producer를 실행: docker exec python-dev python /app/producer.py")

print("\n" + "="*70)
print("테스트 완료!")
print("="*70)
print("\n실제 스트리밍 실습을 위해서는:")
print("1. Producer 실행: docker exec python-dev python /app/producer.py --rate 10 --duration 120")
print("2. 별도 터미널에서 Streaming 실행: docker exec python-dev python /app/streaming_consumer.py")

# 세션 정리
spark.stop()
print("\n✓ SparkSession 종료 완료")
