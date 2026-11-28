#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/partitioned-outfile.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT

mixed="SELECT number AS n, multiIf(number % 20 = 0, NULL, number % 20 = 1, '../escape',
    number % 20 = 2, 'NULL', number % 20 = 3, '', number % 20 = 4, '/a\\0b\\n', toString(number % 20)) AS \`key name\`
    FROM numbers(151) LIMIT 145"
settings="SETTINGS max_block_size = 64, max_threads = 1"
${CLICKHOUSE_CLIENT} -q "$mixed FORMAT JSON $settings" > "$work_dir/mixed.json"
${CLICKHOUSE_CLIENT} -q "/* leading comment */ $mixed INTO OUTFILE '$work_dir/mixed' PARTITION BY \`key name\` COMPRESSION 'gzip' FORMAT JSON $settings"

single="SELECT toDate('2026-01-01') AS day, number % 8 AS k, count() AS n
    FROM numbers(99) GROUP BY day, k ORDER BY k DESC LIMIT 3"
${CLICKHOUSE_CLIENT} -q "$single FORMAT JSON" > "$work_dir/single.json"
${CLICKHOUSE_CLIENT} -q "$single INTO OUTFILE '$work_dir/single' PARTITION BY day FORMAT JSON"

${CLICKHOUSE_CLIENT} -q "SELECT toUInt64(number) AS k FROM numbers(0)
    INTO OUTFILE '$work_dir/empty' PARTITION BY k FORMAT JSON; SELECT 42"

python3 - "$work_dir" <<'PYTHON'
import base64
from collections import defaultdict
import datetime
import gzip
import json
from pathlib import Path
import re
import struct
import sys

root = Path(sys.argv[1])


def check_parts(name, column, decode_key, compression):
    expected = json.loads((root / f"{name}.json").read_text())
    directory = root / name
    manifest = json.loads((directory / "manifest.json").read_text())
    assert manifest["version"] == 1
    assert manifest["format"] == "JSON"
    assert manifest["compression"] == compression
    assert manifest["schema"] == expected["meta"]
    assert manifest["partition_column"] == column
    assert manifest["partition_key_encoding"] == "clickhouse-binary-base64"

    paths = {"manifest.json"}
    actual = defaultdict(list)
    for part in manifest["parts"]:
        assert re.fullmatch(r"partition-\d+-part-\d+", part["path"])
        assert part["path"] not in paths
        paths.add(part["path"])
        file = directory / part["path"]
        assert file.stat().st_size == part["bytes"] > 0
        content = gzip.decompress(file.read_bytes()) if compression == "gzip" else file.read_bytes()
        document = json.loads(content)
        assert document["meta"] == expected["meta"]
        assert document["rows"] == len(document["data"]) == part["rows"] > 0
        key = decode_key(base64.b64decode(part["partition_key"], validate=True))
        assert all(row[column] == key for row in document["data"])
        actual[key].extend(document["data"])

    wanted = defaultdict(list)
    for row in expected["data"]:
        wanted[row[column]].append(row)
    assert actual == wanted
    assert paths == {file.name for file in directory.iterdir()}
    return manifest["parts"]


def nullable_string(raw):
    assert raw
    if raw[0] == 1:
        assert raw == b"\x01"
        return None
    assert raw[0] == 0
    assert raw[1] == len(raw) - 2
    return raw[2:].decode()


def date(raw):
    return str(datetime.date(1970, 1, 1) + datetime.timedelta(days=struct.unpack("<H", raw)[0]))


mixed_parts = check_parts("mixed", "key name", nullable_string, "gzip")
assert len(mixed_parts) > 20
assert any(int(part["path"].rsplit("-", 1)[1]) > 0 for part in mixed_parts)
print("mixed blocks and writer eviction")

assert len(check_parts("single", "day", date, "none")) == 1
print("single partition after aggregation, sorting, and LIMIT")

empty = json.loads((root / "empty" / "manifest.json").read_text())
assert empty["schema"] == [{"name": "k", "type": "UInt64"}]
assert empty["parts"] == []
assert {file.name for file in (root / "empty").iterdir()} == {"manifest.json"}
print("empty result")
PYTHON

fail_query()
{
    local query="$1"
    local expected_error="$2"
    if ${CLICKHOUSE_CLIENT} -q "$query" > "$work_dir/failed.out" 2> "$work_dir/failed.err"; then
        echo "Query unexpectedly succeeded: $query" >&2
        return 1
    fi
    grep -Fq "$expected_error" "$work_dir/failed.err"
}

mkdir "$work_dir/existing"
printf 'keep me\n' > "$work_dir/existing/sentinel"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/existing' PARTITION BY k" "already exists"
test "$(cat "$work_dir/existing/sentinel")" = "keep me"
test ! -e "$work_dir/existing/manifest.json"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/missing' PARTITION BY m" "partition column 'm' is missing"
fail_query "SELECT 1 AS k, 1 AS k INTO OUTFILE '$work_dir/ambiguous' PARTITION BY k" "partition column 'k' is ambiguous"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/append' PARTITION BY k APPEND" "does not support APPEND"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/truncate' PARTITION BY k TRUNCATE" "does not support APPEND"
fail_query "SELECT number AS k FROM numbers(1025) INTO OUTFILE '$work_dir/limit' PARTITION BY k" "exceeds the limit of 1024 partitions"
fail_query "SELECT 1 AS k, number FROM numbers(3) INTO OUTFILE '$work_dir/pretty' PARTITION BY k FORMAT PrettyCompact SETTINGS output_format_pretty_max_rows=1" "does not support format 'PrettyCompact'"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/null' PARTITION BY k FORMAT Null" "does not support format 'Null'"
fail_query "SELECT 1 AS k INTO OUTFILE '$work_dir/parquet' PARTITION BY k FORMAT Parquet" "does not support format 'Parquet'"
fail_query "SELECT 1 AS k, 2 AS n, 2 AS n INTO OUTFILE '$work_dir/duplicate-json' PARTITION BY k FORMAT JSON" "requires unique result column names"
for directory in missing ambiguous append truncate limit pretty null parquet duplicate-json; do
    test ! -e "$work_dir/$directory/manifest.json"
done
echo "invalid partitioned exports rejected"

(
    trap '' XFSZ
    ulimit -f 16
    fail_query "SELECT 1 AS k, number FROM numbers(400000)
        INTO OUTFILE '$work_dir/write-error' PARTITION BY k FORMAT TSV" "CANNOT_WRITE_TO_FILE_DESCRIPTOR"
    # This result exceeds the file size limit but fits in the writer buffer.
    fail_query "SELECT 1 AS k, number FROM numbers(10000)
        INTO OUTFILE '$work_dir/finalize-error' PARTITION BY k FORMAT TSV" "CANNOT_WRITE_TO_FILE_DESCRIPTOR"
)
test -f "$work_dir/write-error/partition-0-part-0"
test ! -e "$work_dir/write-error/manifest.json"
test -f "$work_dir/finalize-error/partition-0-part-0"
test ! -e "$work_dir/finalize-error/manifest.json"
echo "write and finalization failures leave no manifest"

${CLICKHOUSE_CLIENT} -q "SELECT 1 AS k, toDateTime(number) AS ts FROM numbers(3) INTO OUTFILE '$work_dir/csv'
    PARTITION BY k FORMAT CSVWithNames SETTINGS format_csv_delimiter=';', output_format_csv_crlf_end_of_line=1, session_timezone='Asia/Tokyo'"
fail_query "SELECT number % 17 AS k, number FROM numbers(16405)
    INTO OUTFILE '$work_dir/parts-limit' PARTITION BY k FORMAT TSV SETTINGS max_block_size=17, max_threads=1" "exceeds the limit of 16384 parts"

python3 - "$work_dir" ${CLICKHOUSE_CLIENT} <<'PYTHON'
import csv
import json
from pathlib import Path
import signal
import subprocess
import sys
import time

root = Path(sys.argv[1])
client = sys.argv[2:]
directory = root / "csv"
manifest = json.loads((directory / "manifest.json").read_text())
assert manifest["format_settings"]["format_csv_delimiter"] == ";"
assert manifest["format_settings"]["session_timezone"] == "Asia/Tokyo"
part, = manifest["parts"]
assert part["rows"] == 3
data = (directory / part["path"]).read_bytes()
assert b"\r" not in data
assert list(csv.reader(data.decode().splitlines(), delimiter=manifest["format_settings"]["format_csv_delimiter"])) == [
    ["k", "ts"], ["1", "1970-01-01 09:00:00"], ["1", "1970-01-01 09:00:01"], ["1", "1970-01-01 09:00:02"]
]
print("CSV readback using manifest settings")

directory = root / "parts-limit"
assert not (directory / "manifest.json").exists()
assert sum(path.name.startswith("partition-") for path in directory.iterdir()) == 16384
print("part limit leaves no manifest")


def start_export(name):
    directory = root / name
    query = f"""SELECT 1 AS k, number, sleepEachRow(0.1) FROM numbers(40)
        INTO OUTFILE '{directory}' PARTITION BY k FORMAT TSV
        SETTINGS max_block_size=1, max_threads=1, partial_result_on_first_cancel=1"""
    return directory, subprocess.Popen([*client, "-q", query], stdout=subprocess.PIPE, stderr=subprocess.PIPE)


for name in ("cancelled", "publish-error"):
    directory, process = start_export(name)
    with process:
        try:
            deadline = time.monotonic() + 20
            while not (directory / "partition-0-part-0").is_file():
                assert process.poll() is None, process.communicate()
                assert time.monotonic() < deadline, "did not receive a result block"
                time.sleep(0.02)

            manifest = directory / "manifest.json"
            if name == "cancelled":
                process.send_signal(signal.SIGINT)
                process.communicate(timeout=20)
                assert not manifest.exists()
                print("cancellation leaves no manifest")
            else:
                # Force the final rename to fail after the part and temporary manifest are closed.
                manifest.mkdir()
                _, stderr = process.communicate(timeout=20)
                assert process.returncode, stderr
                assert manifest.is_dir() and not list(manifest.iterdir())
                assert json.loads((directory / "manifest.json.tmp").read_text())["parts"][0]["rows"] == 40
                print("publication failure preserves the destination")
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
PYTHON

${CLICKHOUSE_CLIENT} -q "SELECT number FROM numbers(3) INTO OUTFILE '$work_dir/regular.tsv' FORMAT TSVWithNames"
${CLICKHOUSE_CLIENT} -q "SELECT number FROM numbers(3, 2) INTO OUTFILE '$work_dir/regular.tsv' APPEND FORMAT TSVWithNames"
cat "$work_dir/regular.tsv"
