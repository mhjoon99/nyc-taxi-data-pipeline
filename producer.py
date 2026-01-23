"""
NYC Taxi Kafka Producer
=======================

NYC Taxi 데이터를 Kafka 토픽으로 스트리밍합니다.
실제 택시 운행을 시뮬레이션하여 실시간 데이터 처리를 학습합니다.

실행 방법:
    docker exec -it python-dev python producer.py

옵션:
    python producer.py --rate 10           # 초당 10건 전송 (기본값)
    python producer.py --rate 100          # 초당 100건 전송
    python producer.py --duration 60       # 60초 동안 실행
    python producer.py --realtime          # 실제 시간 간격으로 전송 (pickup_datetime 기준)
"""

import json
import time
import argparse
from datetime import datetime
from pathlib import Path
from confluent_kafka import Producer
import pyarrow.parquet as pq
import pandas as pd

# =============================================================================
# 설정
# =============================================================================
KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC_NAME = "nyc-taxi-trips"
DATA_DIR = Path("/data")


def delivery_callback(err, msg):
    """메시지 전송 결과 콜백"""
    if err:
        print(f"전송 실패: {err}")


def load_taxi_data(file_path: Path, limit: int = 0) -> pd.DataFrame:
    """Parquet 파일에서 택시 데이터 로드"""
    print(f"데이터 로드 중: {file_path}")

    table = pq.read_table(file_path)
    df = table.to_pandas()

    if limit > 0:
        df = df.head(limit)

    print(f"로드 완료: {len(df):,}건")
    return df


def prepare_message(row: pd.Series) -> dict:
    """DataFrame 행을 Kafka 메시지로 변환"""
    message = {}

    for col, value in row.items():
        # NaN 처리
        if pd.isna(value):
            message[col] = None
        # datetime 처리
        elif isinstance(value, (pd.Timestamp, datetime)):
            message[col] = value.isoformat()
        # numpy 타입 처리
        elif hasattr(value, "item"):
            message[col] = value.item()
        else:
            message[col] = value

    # 이벤트 시간 추가 (현재 시간 기준)
    message["event_time"] = datetime.now().isoformat()

    return message


def find_data_file() -> Path:
    """데이터 파일 찾기"""
    # 샘플 파일 우선
    sample_files = list(DATA_DIR.glob("*_sample.parquet"))
    if sample_files:
        return sample_files[0]

    # 일반 파일
    parquet_files = list(DATA_DIR.glob("*.parquet"))
    if parquet_files:
        return parquet_files[0]

    raise FileNotFoundError(
        f"데이터 파일을 찾을 수 없습니다.\n"
        f"먼저 다음 명령으로 데이터를 다운로드하세요:\n"
        f"  python download_data.py --sample 10000"
    )


def main():
    parser = argparse.ArgumentParser(description="NYC Taxi Kafka Producer")
    parser.add_argument("--rate", type=int, default=10,
                        help="초당 전송 건수 (기본값: 10)")
    parser.add_argument("--duration", type=int, default=0,
                        help="실행 시간(초), 0이면 전체 데이터 전송 (기본값: 0)")
    parser.add_argument("--limit", type=int, default=0,
                        help="전송할 최대 건수, 0이면 전체 (기본값: 0)")
    parser.add_argument("--file", type=str, default="",
                        help="데이터 파일 경로 (기본값: 자동 탐색)")
    args = parser.parse_args()

    # 데이터 파일 찾기
    if args.file:
        data_file = Path(args.file)
    else:
        data_file = find_data_file()

    # Producer 설정
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "nyc-taxi-producer",
    }

    producer = Producer(config)

    print("=" * 60)
    print("NYC Taxi Kafka Producer")
    print("=" * 60)
    print(f"Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic: {TOPIC_NAME}")
    print(f"Data File: {data_file}")
    print(f"Rate: {args.rate} events/sec")
    print(f"Duration: {'전체 데이터' if args.duration == 0 else f'{args.duration}초'}")
    print("=" * 60)

    # 데이터 로드
    df = load_taxi_data(data_file, args.limit)

    print()
    print("Ctrl+C로 종료")
    print()

    start_time = time.time()
    total_sent = 0
    interval = 1.0 / args.rate  # 이벤트 간 간격

    try:
        for idx, row in df.iterrows():
            # 실행 시간 체크
            if args.duration > 0 and (time.time() - start_time) >= args.duration:
                print(f"\n{args.duration}초 경과. 종료합니다.")
                break

            # 메시지 생성 및 전송
            message = prepare_message(row)
            message_json = json.dumps(message, default=str)

            # 파티션 키: pickup 위치의 LocationID (있는 경우)
            key = str(message.get("PULocationID", "unknown"))

            producer.produce(
                topic=TOPIC_NAME,
                key=key,
                value=message_json,
                callback=delivery_callback,
            )

            total_sent += 1

            # 10건마다 상태 출력
            if total_sent % 10 == 0:
                elapsed = time.time() - start_time
                rate = total_sent / elapsed if elapsed > 0 else 0

                # 주요 정보 추출
                pickup_time = message.get("tpep_pickup_datetime", message.get("lpep_pickup_datetime", "N/A"))
                fare = message.get("fare_amount", 0) or 0
                distance = message.get("trip_distance", 0) or 0

                print(
                    f"[{datetime.now().strftime('%H:%M:%S')}] "
                    f"전송: {total_sent:,}건 | 속도: {rate:.1f}/sec | "
                    f"거리: {distance:.1f}mi | 요금: ${fare:.2f}"
                )

            # 버퍼 flush
            producer.poll(0)

            # 속도 제어
            time.sleep(interval)

    except KeyboardInterrupt:
        print("\n\n중단됨!")
    finally:
        # 남은 메시지 전송 완료
        producer.flush()

        elapsed = time.time() - start_time
        print()
        print("=" * 60)
        print("전송 완료!")
        print(f"  총 전송: {total_sent:,}건")
        print(f"  실행 시간: {elapsed:.1f}초")
        print(f"  평균 속도: {total_sent / elapsed:.1f} events/sec" if elapsed > 0 else "")
        print("=" * 60)


if __name__ == "__main__":
    main()
