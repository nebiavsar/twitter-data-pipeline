#!/usr/bin/env python3
"""
Apache Flink Streaming Job (PyFlink) - Use Case A (Real-Time Complaint Alerting)

Important note about PyFlink 1.17:
- PyFlink does NOT support implementing custom sinks purely in Python (e.g., RichSinkFunction).
- Therefore, for persistence we do the HDFS write as a side-effect inside a `map()` operator.

Pipeline:
- Source: Kafka topic `tweets_topic` (DataStream Kafka connector)
- Output #1 (alerts): prints negative tweets to stdout
- Output #2 (persistence): writes each tweet as an Avro file to HDFS via WebHDFS (partitioned by dt)

WebHDFS is used so we don't need Hadoop client jars inside Flink containers.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from io import BytesIO
from typing import Any, Dict, List, Optional

import requests
from fastavro import parse_schema, writer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer


AVRO_SCHEMA = {
    "type": "record",
    "name": "Tweet",
    "namespace": "twitter.stream",
    "fields": [
        {"name": "tweet_id", "type": "string"},
        {"name": "airline_sentiment", "type": "string"},
        {"name": "airline", "type": "string"},
        {"name": "retweet_count", "type": "int"},
        {"name": "text", "type": "string"},
        {"name": "tweet_created", "type": "string"},
    ],
}
PARSED_SCHEMA = parse_schema(AVRO_SCHEMA)


def _today_partition_dt() -> str:
    # Use UTC date for deterministic partitioning in containers.
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _safe_int(v: Any, default: int = 0) -> int:
    try:
        return int(v)
    except Exception:
        return default


def parse_tweet_json(raw: str) -> Optional[Dict[str, Any]]:
    try:
        obj = json.loads(raw)
        if not isinstance(obj, dict):
            return None
        return {
            "tweet_id": str(obj.get("tweet_id", "")),
            "airline_sentiment": str(obj.get("airline_sentiment", "")),
            "airline": str(obj.get("airline", "")),
            "retweet_count": _safe_int(obj.get("retweet_count", 0), 0),
            "text": str(obj.get("text", "")),
            "tweet_created": str(obj.get("tweet_created", "")),
        }
    except Exception:
        return None


def format_alert(tweet: Dict[str, Any]) -> str:
    airline = tweet.get("airline") or "Unknown"
    text = tweet.get("text") or ""
    return f"ALERT [{airline}]: {text}"


@dataclass(frozen=True)
class WebHdfsConfig:
    # In docker-compose, NameNode UI is exposed at 9870 and WebHDFS is enabled.
    base_url: str = "http://namenode:9870"
    user: str = "root"
    hdfs_dir: str = "/project/streamed_tweets_avro"


_WEBHDFS_CFG = WebHdfsConfig(
    base_url=os.getenv("WEBHDFS_BASE_URL", "http://namenode:9870"),
    user=os.getenv("WEBHDFS_USER", "root"),
    hdfs_dir=os.getenv("HDFS_STREAM_DIR", "/project/streamed_tweets_avro"),
)

_WRITE_EVERY_N_LOG = int(os.getenv("WRITE_PROGRESS_EVERY", "100"))
_write_count = 0


def _webhdfs_url(cfg: WebHdfsConfig, path: str, op: str, extra_qs: str = "") -> str:
    qs = f"op={op}&user.name={cfg.user}"
    if extra_qs:
        qs = f"{qs}&{extra_qs}"
    return f"{cfg.base_url}/webhdfs/v1{path}?{qs}"


def _mkdirs(cfg: WebHdfsConfig, hdfs_path: str) -> None:
    url = _webhdfs_url(cfg, hdfs_path, "MKDIRS")
    resp = requests.put(url, timeout=30)
    resp.raise_for_status()


def _create_file(cfg: WebHdfsConfig, hdfs_file_path: str, data: bytes) -> None:
    # WebHDFS CREATE is a 2-step redirect: first request returns 307 with Location.
    init_url = _webhdfs_url(cfg, hdfs_file_path, "CREATE", "overwrite=true")
    r1 = requests.put(init_url, allow_redirects=False, timeout=30)
    if r1.status_code not in (307, 201):
        r1.raise_for_status()
    if r1.status_code == 201:
        return
    location = r1.headers.get("Location")
    if not location:
        raise RuntimeError("WebHDFS CREATE missing redirect Location header")
    r2 = requests.put(location, data=data, timeout=60)
    r2.raise_for_status()


def persist_to_hdfs_avro(tweet: Dict[str, Any]) -> str:
    """
    Side-effect function executed inside a map() operator.
    Writes a single-record Avro file to HDFS via WebHDFS.

    Returns a progress string occasionally (every N writes) so we can attach a low-noise print sink.
    """
    global _write_count
    if not tweet:
        return ""

    dt = _today_partition_dt()
    partition_dir = f"{_WEBHDFS_CFG.hdfs_dir}/dt={dt}"
    _mkdirs(_WEBHDFS_CFG, partition_dir)

    bio = BytesIO()
    writer(bio, PARSED_SCHEMA, [tweet])
    payload = bio.getvalue()

    fname = f"tweet_{dt}_{int(time.time())}_{uuid.uuid4().hex[:8]}.avro"
    hdfs_file = f"{partition_dir}/{fname}"
    _create_file(_WEBHDFS_CFG, hdfs_file, payload)

    _write_count += 1
    if _WRITE_EVERY_N_LOG > 0 and (_write_count % _WRITE_EVERY_N_LOG == 0):
        return f"[persist] wrote {_write_count} avro files (latest: {hdfs_file})"
    return ""


def build_env() -> StreamExecutionEnvironment:
    env = StreamExecutionEnvironment.get_execution_environment()
    # Keep parallelism low for demo stability (fewer output files).
    env.set_parallelism(int(os.getenv("FLINK_PARALLELISM", "1")))
    return env


def main() -> None:
    env = build_env()

    kafka_props = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        "group.id": os.getenv("KAFKA_GROUP_ID", "flink-streaming-job"),
        "auto.offset.reset": os.getenv("KAFKA_AUTO_OFFSET_RESET", "earliest"),
    }

    topic = os.getenv("KAFKA_TOPIC", "tweets_topic")
    consumer = FlinkKafkaConsumer([topic], SimpleStringSchema(), kafka_props)

    stream = env.add_source(consumer).name("kafka_source")

    tweets = (
        stream.map(parse_tweet_json, output_type=Types.PICKLED_BYTE_ARRAY())
        .filter(lambda x: x is not None)
        .name("parse_json")
    )

    # Output #1: alerts
    (
        tweets.filter(lambda t: t.get("airline_sentiment") == "negative")
        .map(format_alert, output_type=Types.STRING())
        .name("alerts")
        .print()
    )

    # Output #2: persistence (side-effect in map) + low-noise progress print
    (
        tweets.map(persist_to_hdfs_avro, output_type=Types.STRING())
        .filter(lambda s: s is not None and s != "")
        .name("persist_progress")
        .print()
    )

    env.execute("twitter_streaming_usecase_a")


if __name__ == "__main__":
    main()
