This folder contains utilities for running and testing sources.

## PostgreSQL CDC

Run [postgres_cdc_heartbeat.sh](postgres_cdc_heartbeat.sh) outside RisingWave
to emit periodic logical messages on the primary for an idle publication.
See the [setup and monitoring guide](../../docs/dev/src/connector/intro.md#optional-postgresql-cdc-heartbeat-on-the-primary).

## Kafka

`e2e_test/source_legacy/basic/scripts/test_data` contains the data. Filename's convention is `<topic_name>.<n_partitions>`.

- If `<topic_name>` ends with `bin`, the whole file is a message with binary data.
- If `<topic_name>` ends with `avro_json` or `json_schema`:
    - The first line is the schema. Key and value are separated by `^`.
    - The rest of the lines are messages in JSON format. Key and value are separated by `^`.
    - Produced to Kafka with `schema_registry_producer.py` (serialized to Avro or JSON)
- Otherwise, each line is a message, and key/value is separated by `^`.
