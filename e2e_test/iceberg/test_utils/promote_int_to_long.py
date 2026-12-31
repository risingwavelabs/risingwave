"""Change the type of an int column of an Iceberg table to long, like another writer does.

Usage: promote_int_to_long.py <S3 endpoint> <table location> <column>

Only for tables of the storage catalog. It writes a new metadata file with a new current schema, and no snapshot.
"""

import json
import subprocess
import sys

endpoint, location, column = sys.argv[1:]
metadata_dir = f"{endpoint}/{location.removeprefix('s3://')}/metadata"


def s3(path, *args, data=None):
    command = ["curl", "-sS", "--fail", "--aws-sigv4", "aws:amz:us-west-2:s3"]
    command += ["--user", "hummockadmin:hummockadmin", *args, f"{metadata_dir}/{path}"]
    return subprocess.run(command, input=data, capture_output=True, text=True, check=True).stdout


def put(path, data):
    s3(path, "-X", "PUT", "--data-binary", "@-", data=data)


version = int(s3("version-hint.text"))
metadata = json.loads(s3(f"v{version}.metadata.json"))
current = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])

promoted = json.loads(json.dumps(current))
promoted["schema-id"] = max(s["schema-id"] for s in metadata["schemas"]) + 1
field = next(f for f in promoted["fields"] if f["name"] == column)
assert field["type"] == "int", field
field["type"] = "long"
metadata["schemas"].append(promoted)
metadata["current-schema-id"] = promoted["schema-id"]

put(f"v{version + 1}.metadata.json", json.dumps(metadata))
put("version-hint.text", str(version + 1))
