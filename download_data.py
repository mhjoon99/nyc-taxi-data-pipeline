"""
NYC Taxi 데이터 다운로드 스크립트
==================================

NYC Taxi & Limousine Commission (TLC) Trip Record Data를 다운로드합니다.
공식 데이터 소스: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

실행 방법:
    docker exec -it python-dev python download_data.py

옵션:
    python download_data.py --year 2024 --month 1       # 특정 월 다운로드
    python download_data.py --sample 10000              # 10,000건만 샘플링
    python download_data.py --taxi-type green           # Green Taxi 데이터
"""

import os
import argparse
import requests
from pathlib import Path

# =============================================================================
# 설정
# =============================================================================
DATA_DIR = Path("/data")
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

# 택시 타입별 파일명 패턴
TAXI_TYPES = {
    "yellow": "yellow_tripdata",
    "green": "green_tripdata",
    "fhv": "fhv_tripdata",  # For-Hire Vehicle
    "fhvhv": "fhvhv_tripdata",  # High Volume For-Hire Vehicle (Uber, Lyft)
}


def download_file(url: str, dest_path: Path, chunk_size: int = 8192) -> bool:
    """파일 다운로드 (진행률 표시)"""
    print(f"다운로드 중: {url}")
    print(f"저장 위치: {dest_path}")

    try:
        response = requests.get(url, stream=True)
        response.raise_for_status()

        total_size = int(response.headers.get("content-length", 0))
        downloaded = 0

        with open(dest_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=chunk_size):
                f.write(chunk)
                downloaded += len(chunk)
                if total_size > 0:
                    progress = downloaded / total_size * 100
                    print(f"\r진행률: {progress:.1f}% ({downloaded:,} / {total_size:,} bytes)", end="")

        print(f"\n다운로드 완료: {dest_path.name} ({downloaded:,} bytes)")
        return True

    except requests.exceptions.RequestException as e:
        print(f"\n다운로드 실패: {e}")
        return False


def sample_parquet(input_path: Path, output_path: Path, sample_size: int) -> None:
    """Parquet 파일에서 샘플링"""
    print(f"\n샘플링 중: {sample_size:,}건")

    try:
        import pyarrow.parquet as pq
        import pandas as pd

        # Parquet 파일 읽기
        table = pq.read_table(input_path)
        df = table.to_pandas()

        print(f"원본 데이터: {len(df):,}건")

        # 샘플링
        if len(df) > sample_size:
            df = df.sample(n=sample_size, random_state=42)

        # 저장
        df.to_parquet(output_path, index=False)
        print(f"샘플링 완료: {output_path.name} ({len(df):,}건)")

    except Exception as e:
        print(f"샘플링 실패: {e}")


def generate_sample_data(output_path: Path, n_records: int = 10000) -> bool:
    """샘플 NYC Taxi 데이터 생성 (다운로드 실패 시 fallback)"""
    print(f"\n샘플 데이터 생성 중: {n_records:,}건")
    print("(NYC TLC 공식 데이터와 동일한 스키마)")

    try:
        import pandas as pd
        import numpy as np
        from datetime import datetime, timedelta
        import random

        random.seed(42)
        np.random.seed(42)

        # 기준 날짜
        base_date = datetime(2023, 1, 1)

        # 데이터 생성
        data = []
        for i in range(n_records):
            pickup_time = base_date + timedelta(
                days=random.randint(0, 30),
                hours=random.randint(0, 23),
                minutes=random.randint(0, 59),
                seconds=random.randint(0, 59)
            )
            trip_duration = timedelta(minutes=random.randint(5, 60))
            dropoff_time = pickup_time + trip_duration

            distance = round(random.uniform(0.5, 15), 2)
            fare = round(2.5 + distance * 2.5 + random.uniform(-2, 5), 2)
            tip = round(fare * random.uniform(0, 0.25), 2) if random.random() > 0.3 else 0
            tolls = round(random.uniform(0, 6.55), 2) if random.random() > 0.85 else 0
            total = round(fare + tip + tolls + 0.5 + 2.5, 2)

            data.append({
                "VendorID": random.choice([1, 2]),
                "tpep_pickup_datetime": pickup_time,
                "tpep_dropoff_datetime": dropoff_time,
                "passenger_count": random.randint(1, 4),
                "trip_distance": distance,
                "RatecodeID": random.choices([1, 2, 3, 4, 5, 6], weights=[85, 5, 3, 3, 2, 2])[0],
                "store_and_fwd_flag": random.choice(["N", "Y"]) if random.random() > 0.95 else "N",
                "PULocationID": random.randint(1, 265),
                "DOLocationID": random.randint(1, 265),
                "payment_type": random.choices([1, 2, 3, 4], weights=[70, 25, 3, 2])[0],
                "fare_amount": fare,
                "extra": random.choice([0, 0.5, 1, 2.5]),
                "mta_tax": 0.5,
                "tip_amount": tip,
                "tolls_amount": tolls,
                "improvement_surcharge": 0.3,
                "total_amount": total,
                "congestion_surcharge": 2.5 if random.random() > 0.3 else 0,
                "Airport_fee": 1.25 if random.random() > 0.9 else 0,
            })

        df = pd.DataFrame(data)

        # Spark 호환 형식으로 저장 (microsecond 정밀도)
        df.to_parquet(output_path, index=False, coerce_timestamps='us')

        print(f"샘플 데이터 생성 완료: {output_path.name}")
        print(f"레코드 수: {len(df):,}건")
        return True

    except Exception as e:
        print(f"샘플 데이터 생성 실패: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="NYC Taxi 데이터 다운로드")
    parser.add_argument("--year", type=int, default=2024, help="연도 (기본값: 2024)")
    parser.add_argument("--month", type=int, default=1, help="월 (기본값: 1)")
    parser.add_argument("--taxi-type", type=str, default="yellow",
                        choices=list(TAXI_TYPES.keys()),
                        help="택시 타입 (기본값: yellow)")
    parser.add_argument("--sample", type=int, default=0,
                        help="샘플링 건수 (0이면 전체 데이터)")
    args = parser.parse_args()

    # 데이터 디렉토리 생성
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    # 파일명 생성
    file_prefix = TAXI_TYPES[args.taxi_type]
    file_name = f"{file_prefix}_{args.year}-{args.month:02d}.parquet"
    url = f"{BASE_URL}/{file_name}"

    # 다운로드 경로
    dest_path = DATA_DIR / file_name

    print("=" * 60)
    print("NYC Taxi 데이터 다운로드")
    print("=" * 60)
    print(f"택시 타입: {args.taxi_type}")
    print(f"기간: {args.year}년 {args.month}월")
    print(f"URL: {url}")
    print("=" * 60)

    # 이미 존재하는지 확인
    if dest_path.exists() and dest_path.stat().st_size > 1000:
        print(f"파일이 이미 존재합니다: {dest_path}")
        file_size = dest_path.stat().st_size
        print(f"파일 크기: {file_size:,} bytes")
    else:
        # 다운로드 시도
        success = download_file(url, dest_path)
        if not success or (dest_path.exists() and dest_path.stat().st_size < 1000):
            print("\n" + "=" * 60)
            print("다운로드 실패! 샘플 데이터를 생성합니다...")
            print("=" * 60)
            # 샘플 데이터 생성 (fallback)
            sample_size = args.sample if args.sample > 0 else 10000
            if not generate_sample_data(dest_path, sample_size):
                print("샘플 데이터 생성도 실패했습니다.")
                return
            # 샘플 데이터를 생성한 경우 추가 샘플링 불필요
            args.sample = 0

    # 샘플링 (옵션)
    if args.sample > 0:
        sample_path = DATA_DIR / f"{file_prefix}_{args.year}-{args.month:02d}_sample.parquet"
        sample_parquet(dest_path, sample_path, args.sample)

    print("\n" + "=" * 60)
    print("완료!")
    print("=" * 60)

    # 데이터 미리보기
    try:
        import pyarrow.parquet as pq

        file_to_read = dest_path
        if args.sample > 0:
            file_to_read = DATA_DIR / f"{file_prefix}_{args.year}-{args.month:02d}_sample.parquet"

        table = pq.read_table(file_to_read)
        print(f"\n데이터 스키마:")
        print(table.schema)
        print(f"\n총 레코드 수: {table.num_rows:,}")

    except Exception as e:
        print(f"데이터 미리보기 실패: {e}")


if __name__ == "__main__":
    main()
