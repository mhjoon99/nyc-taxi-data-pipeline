#!/usr/bin/env python3
"""
NYC Taxi DataFrame API 실습 코드 테스트 실행 스크립트
Docker 컨테이너 환경에서 주요 기능들을 검증합니다.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum, avg, min, max, hour, dayofweek,
    to_date, when, round as spark_round
)
import glob
import os

print("="*70)
print("NYC Taxi DataFrame API 실습 테스트")
print("="*70)

# SparkSession 생성
print("\n[1] SparkSession 생성 중...")
spark = SparkSession.builder \
    .appName("NYC-Taxi-Test") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", 4) \
    .config("spark.driver.memory", "1g") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print(f"✓ SparkSession 생성 완료 (Spark 버전: {spark.version})")

# 데이터 로드
DATA_DIR = "/data"
print(f"\n[2] 데이터 로드 중... (경로: {DATA_DIR})")

parquet_files = glob.glob(f"{DATA_DIR}/*.parquet")
if not parquet_files:
    print("❌ 데이터 파일이 없습니다!")
    spark.stop()
    exit(1)

data_file = parquet_files[0]
print(f"✓ 데이터 파일 발견: {os.path.basename(data_file)}")

df_taxi = spark.read.parquet(data_file)
total_count = df_taxi.count()
print(f"✓ 데이터 로드 완료: {total_count:,}건")

# 스키마 확인
print("\n[3] 스키마 확인")
df_taxi.printSchema()

# 샘플 데이터
print("\n[4] 샘플 데이터 (5건)")
df_taxi.select(
    "tpep_pickup_datetime", "PULocationID", "DOLocationID",
    "trip_distance", "fare_amount", "total_amount"
).limit(5).show(truncate=False)

# 데이터 클리닝
print("\n[5] 데이터 클리닝 중...")
df_clean = df_taxi.filter(
    (col("fare_amount") >= 2.5) &
    (col("fare_amount") <= 200) &
    (col("trip_distance") > 0) &
    (col("trip_distance") <= 100) &
    (col("total_amount") > 0) &
    (col("passenger_count") > 0) &
    (col("passenger_count") <= 6)
)

clean_count = df_clean.count()
removed = total_count - clean_count
print(f"✓ 원본: {total_count:,}건")
print(f"✓ 클리닝 후: {clean_count:,}건")
print(f"✓ 제거: {removed:,}건 ({removed/total_count*100:.1f}%)")

# 시간 정보 추가
print("\n[6] 시간 정보 추가 중...")
df_enriched = df_clean \
    .withColumn("pickup_hour", hour("tpep_pickup_datetime")) \
    .withColumn("pickup_date", to_date("tpep_pickup_datetime")) \
    .withColumn(
        "time_of_day",
        when((col("pickup_hour") >= 6) & (col("pickup_hour") < 12), "Morning")
        .when((col("pickup_hour") >= 12) & (col("pickup_hour") < 18), "Afternoon")
        .when((col("pickup_hour") >= 18) & (col("pickup_hour") < 22), "Evening")
        .otherwise("Night")
    )

print("✓ 시간 정보 추가 완료")
print("\n샘플 데이터:")
df_enriched.select(
    "tpep_pickup_datetime", "pickup_hour", "time_of_day"
).limit(5).show(truncate=False)

# 시간대별 통계
print("\n[7] 시간대별 운행 통계")
time_stats = df_enriched.groupBy("time_of_day").agg(
    count("*").alias("trip_count"),
    spark_round(avg("fare_amount"), 2).alias("avg_fare"),
    spark_round(avg("trip_distance"), 2).alias("avg_distance")
).orderBy("time_of_day")

time_stats.show(truncate=False)

# 시간별 상세 분석
print("\n[8] 시간별 운행 통계 (0-23시)")
hourly_stats = df_enriched.groupBy("pickup_hour").agg(
    count("*").alias("trip_count"),
    spark_round(avg("fare_amount"), 2).alias("avg_fare")
).orderBy("pickup_hour")

hourly_stats.show(24, truncate=False)

# 기술 통계
print("\n[9] 주요 지표 기술 통계")
df_enriched.select(
    "trip_distance", "fare_amount", "tip_amount", "total_amount"
).describe().show()

# 상위 지역 분석
print("\n[10] 승차 지역 TOP 10")
df_enriched.groupBy("PULocationID").agg(
    count("*").alias("pickup_count"),
    spark_round(avg("fare_amount"), 2).alias("avg_fare")
).orderBy(col("pickup_count").desc()).limit(10).show(truncate=False)

print("\n" + "="*70)
print("테스트 완료!")
print("="*70)

# 세션 정리
spark.stop()
print("\n✓ SparkSession 종료 완료")
