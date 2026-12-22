import asyncio
import time
import json
import os
import re
import urllib.request
from nats.aio.client import Client as NATS
from nats.js.api import StreamConfig
import psycopg2

NATS_SERVER = os.environ.get("NATS_SERVER_URL", os.environ.get("RISEDEV_NATS_SERVER_URL", "nats://nats-server:4222"))
COMPUTE_METRICS_URL = os.environ.get("RW_COMPUTE_METRICS_URL", "http://127.0.0.1:1222/metrics")

async def create_stream(stream_name: str, subjects: str):
    # Create a NATS client
    nc = NATS()

    try:
        # Connect to the NATS server
        await nc.connect(servers=[NATS_SERVER])

        # split subjects by comma
        subjects = subjects.split(",")
        # Enable JetStream
        js = nc.jetstream()
        stream_config = StreamConfig(
            name=stream_name,
            subjects=subjects,
            retention="limits",  # Retention policy (limits, interest, or workqueue)
            max_msgs=1000,       # Maximum number of messages to retain
            max_bytes=10 * 1024 * 1024,  # Maximum size of messages in bytes
            max_age=0,           # Maximum age of messages (0 means unlimited)
            storage="file",      # Storage type (file or memory)
        )

        # Add the stream
        await js.add_stream(stream_config)
        print(f"Stream '{stream_name}' added successfully with subjects {subjects}.")

    except Exception as e:
        print(f"Error: {e}")

    finally:
        # Close the connection
        await nc.close()
        print("Disconnected from NATS server.")

async def produce_message(subject: str, with_headers: bool = False):
    nc = NATS()
    await nc.connect(servers=[NATS_SERVER])
    js = nc.jetstream()
    for i in range(100):
        payload = str.encode(json.dumps({"i": i}))
        if with_headers:
            headers = {"foo": "bar", "hop": str(i)}
            await js.publish(subject, payload, headers=headers)
        else:
            await js.publish(subject, payload)

    await nc.close()


async def consume_message(_stream_name: str, subject: str):
    nc = NATS()
    await nc.connect(servers=[NATS_SERVER])
    js = nc.jetstream()
    consumer = await js.pull_subscribe(subject)
    for i in range(100):
        msgs = await consumer.fetch(1)
        for msg in msgs:
            print(msg.data)
            await msg.ack()


def validate_state_table_item(table_name: str, expect_count: int):
    conn = psycopg2.connect(
        host="localhost",
        port="4566",
        user="root",
        database="dev"
    )
    # query for the internal table name and make sure it exists
    result_count = 0
    with conn.cursor() as cursor:
        cursor.execute(f"select name from rw_internal_table_info where job_name = '{table_name}'")
        results = cursor.fetchall()
        assert len(results) == 1, f"Expected exactly one internal table matching {table_name}, found {len(results)}"
        internal_table_name = results[0][0]
        print(f"Found internal table: {internal_table_name}")
        for _ in range(10):
            cursor.execute(f"SELECT * FROM {internal_table_name}")
            results = cursor.fetchall()
            print(f"Get items from state table: {results}")
            result_count = len(results)
            if result_count == expect_count:
                print(f"Found {expect_count} items in {internal_table_name}")
                return
            print(f"Waiting for {internal_table_name} to have {expect_count} items, got {result_count}. Retry...")
            time.sleep(0.5)
    raise Exception(f"Failed to find {expect_count} items in {internal_table_name}, expected {expect_count}, got {result_count}")


async def ensure_all_ack(stream_name: str, consumer_name: str):
    nc = NATS()
    await nc.connect(servers=[NATS_SERVER])
    js = nc.jetstream()

    # Get consumer info
    consumer = await js.consumer_info(stream_name, consumer_name)
    print(f"Consumer stats for {consumer_name} on stream {stream_name}:")
    print(f"  Delivered: {consumer.delivered.consumer_seq}")
    print(f"  Ack Pending: {consumer.num_pending}")
    print(f"  Redelivered: {consumer.num_redelivered}")
    print(f"  Waiting: {consumer.num_waiting}")

    if consumer.num_pending > 0:
        raise Exception(f"Consumer {consumer_name} on stream {stream_name} has {consumer.num_pending} pending messages")
    await nc.close()


METRIC_LINE = re.compile(r'^(\w+)\{(.*)\}\s+(\S+)$')
METRIC_LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def read_ack_metrics(metrics: str, source_name: str):
    """Return the NATS JetStream ack success count and failure counts by error type of one source."""
    success = 0.0
    failures = {}
    for line in metrics.splitlines():
        match = METRIC_LINE.match(line)
        if not match:
            continue
        name, labels, value = match.groups()
        labels = dict(METRIC_LABEL.findall(labels))
        if labels.get("source_name") != source_name or labels.get("connector_type") != "nats_jetstream":
            continue
        if name == "source_connector_ack_success_count":
            success += float(value)
        elif name == "source_connector_ack_failure_count":
            error_type = labels.get("error_type")
            failures[error_type] = failures.get(error_type, 0.0) + float(value)
    return success, failures


def validate_ack_metrics(source_name: str, timeout_secs: int = 60):
    """Check that acks of a source are reported as successes and never as failures."""
    deadline = time.time() + timeout_secs
    while True:
        with urllib.request.urlopen(COMPUTE_METRICS_URL, timeout=5) as response:
            metrics = response.read().decode()
        success, failures = read_ack_metrics(metrics, source_name)
        failures = {error_type: count for error_type, count in failures.items() if count > 0}
        print(f"Acks of {source_name}: success={success}, failures={failures}")
        if failures:
            raise Exception(f"NATS JetStream acks of {source_name} were counted as failures: {failures}")
        if success > 0:
            return
        if time.time() >= deadline:
            raise Exception(f"No successful NATS JetStream ack of {source_name} within {timeout_secs}s")
        time.sleep(1)


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python operation.py <command> <stream_name> <subject> [table_name] [expect_count]")
        sys.exit(1)

    command = sys.argv[1]
    if command in ["create_stream", "produce_stream", "produce_stream_with_headers"]:
        if len(sys.argv) != 4:
            print("Error: Both stream name and subject are required")
            sys.exit(1)
        stream_name = sys.argv[2]
        subject = sys.argv[3]

        if command == "create_stream":
            asyncio.run(create_stream(stream_name, subject))
        elif command == "produce_stream":
            asyncio.run(produce_message(subject))
        elif command == "produce_stream_with_headers":
            asyncio.run(produce_message(subject, with_headers=True))
    elif command == "validate_state":
        if len(sys.argv) != 4:
            print("Error: Both table name and expected count are required")
            sys.exit(1)
        table_name = sys.argv[2]
        expect_count = int(sys.argv[3])
        validate_state_table_item(table_name, expect_count)
    elif command == "ensure_all_ack":
        if len(sys.argv) != 4:
            print("Error: Both stream name and consumer name are required")
            sys.exit(1)
        stream_name = sys.argv[2]
        consumer_name = sys.argv[3]
        asyncio.run(ensure_all_ack(stream_name, consumer_name))
    elif command == "validate_ack_metrics":
        if len(sys.argv) != 3:
            print("Error: Source name is required")
            sys.exit(1)
        validate_ack_metrics(sys.argv[2])
    else:
        print(f"Unknown command: {command}")
        print("Supported commands: create_stream, produce_stream, produce_stream_with_headers, validate_state, ensure_all_ack, validate_ack_metrics")
        sys.exit(1)
