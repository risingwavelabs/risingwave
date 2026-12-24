#!/usr/bin/env python3

import json
import os
import subprocess
import sys

MAIN_CRON_PIPELINE = "ci/workflows/main-cron.yml"

# Add new test keys here.
INTEGRATION_TESTS = [
    "test-notify",
    "ad-click-json",
    "ad-ctr-json",
    "cdn-metrics-json",
    "clickstream-json",
    "livestream-json",
    "livestream-protobuf",
    "prometheus-json",
    "schema-registry-json",
    "mysql-cdc-json",
    "postgres-cdc-json",
    "mongodb-cdc-json",
    "mysql-sink-json",
    "postgres-sink-json",
    "iceberg-cdc-json",
    "iceberg-sink-none",
    "iceberg-source-none",
    "twitter-json",
    "twitter-protobuf",
    "twitter-pulsar-json",
    "debezium-mysql-json",
    "debezium-postgres-json",
    "debezium-sqlserver-json",
    "tidb-cdc-sink-json",
    "kinesis-s3-source-json",
    "clickhouse-sink-json",
    "cockroach-sink-json",
    "kafka-cdc-sink-json",
    "cassandra-and-scylladb-sink-json",
    "elasticsearch-sink-json",
    "redis-sink-json",
    "big-query-sink-json",
    "vector-json",
    "nats-json",
    "nats-protobuf",
    "mqtt-json",
    "doris-sink-json",
    "starrocks-sink-json",
    "deltalake-sink-json",
    "pinot-sink-json",
    "presto-trino-json",
    "client-library-none",
    "kafka-cdc-json",
]

def get_step_keys(steps):
    keys = []
    for step in steps:
        if "key" in step:
            keys.append(step["key"])
        keys.extend(get_step_keys(step.get("steps", [])))
    return keys

def get_main_cron_tests():
    result = subprocess.run(
        ["buildkite-agent", "pipeline", "upload", "--dry-run", "--format", "json", MAIN_CRON_PIPELINE],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    return get_step_keys(json.loads(result.stdout)["steps"])

def get_failed_tests(tests):
    failed_tests = []
    for test in tests:
        test_status = get_buildkite_test_status(test)
        if test_status == "hard_failed" or test_status == "soft_failed" or test_status == "errored":
            print(f"{test} failed with outcome: {test_status}")
            failed_tests.append(test)
        elif test_status == "passed":
            print(f"{test} passed with outcome: {test_status}")
        elif test_status is None or test_status == "":
            print(f"{test} no outcome, skipping")
        else:
            print(f"{test} failed with unknown outcome: {test_status}")
            failed_tests.append(test)
    return failed_tests

def generate_test_status_message(failed_tests):
    messages = [f"Test {test} failed" for test in failed_tests]
    message = "\n            ".join(messages)
    return message

def get_buildkite_test_status(test):
    result = subprocess.run(f"buildkite-agent step get \"outcome\" --step \"{test}\"", capture_output = True, text = True, shell=True)
    outcome = result.stdout.strip()
    return outcome

def format_cmd(messages):
    cmd=f"""
cat <<- YAML | buildkite-agent pipeline upload
steps:
  - label: "trigger failed test notification"
    command: echo "running failed test notification" && exit 1
    notify:
      - slack:
          channels:
            - "#notification-buildkite"
          message: |
            {messages}
YAML
        """
    return cmd

def get_tests():
    pipeline_name = os.environ['BUILDKITE_PIPELINE_NAME']
    if pipeline_name == "main-cron":
        return get_main_cron_tests()
    elif pipeline_name == "integration-tests":
        return INTEGRATION_TESTS
    else:
        print("Invaild pipeline name!")
        sys.exit(1)

def main():
    tests = get_tests()
    print("--- Getting failed tests")
    failed_tests = get_failed_tests(tests)
    message = generate_test_status_message(failed_tests)
    if message == "":
        print("--- Tests passed, no need to notify")
        return
    else:
        print("--- Some tests failed, notify users")
        cmd = format_cmd(message)
        print(cmd)
        subprocess.run(cmd, shell=True)
        print("notification sent")

main()
