import re
import json
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP

BASE_DIR = Path.home() / "web-log-pipeline"

source = BASE_DIR / "results/kafka_validation_source.txt"

pattern = re.compile(
    r'^(\S+) \S+ \S+ '
    r'\[([^\]]+)\] '
    r'"(\S+) (\S+) (\S+)" '
    r'(\d{3}) (\d+|-) '
    r'"([^"]*)" '
    r'"([^"]*)"'
    r'(?: "([^"]*)")?\s*$'
)

def rounded(value):
    return float(
        Decimal(str(value)).quantize(
            Decimal("0.01"),
            rounding=ROUND_HALF_UP
        )
    )

windows = defaultdict(lambda: {
    "total_requests": 0,
    "successful_requests": 0,
    "failed_requests": 0,
    "client_errors": 0,
    "server_errors": 0,
    "bot_requests": 0,
    "non_bot_requests": 0,
    "total_response_bytes": 0,
    "byte_count": 0
})

total = 0
invalid = 0
metadata_errors = 0
duplicates = 0
seen_offsets = set()

with source.open(encoding="utf-8") as file:

    for line in file:

        total += 1

        parts = line.rstrip("\n").split("\t", 3)

        if len(parts) != 4:
            metadata_errors += 1
            continue

        timestamp, partition, offset, raw = parts

        try:
            millis = int(timestamp.split(":", 1)[1])
            partition_id = int(partition.split(":", 1)[1])
            offset_id = int(offset.split(":", 1)[1])

            if millis < 0:
                raise ValueError("Invalid timestamp")

            ingestion_time = datetime.fromtimestamp(
                millis / 1000,
                tz=timezone.utc
            )

        except (ValueError, IndexError, OverflowError):
            metadata_errors += 1
            continue

        identity = (partition_id, offset_id)

        if identity in seen_offsets:
            duplicates += 1
            continue

        seen_offsets.add(identity)

        match = pattern.fullmatch(raw)

        if not match:
            invalid += 1
            continue

        try:
            datetime.strptime(
                match.group(2),
                "%d/%b/%Y:%H:%M:%S %z"
            )

            status = int(match.group(6))

            if not 100 <= status <= 599:
                raise ValueError("Invalid HTTP status")

        except ValueError:
            invalid += 1
            continue

        response_bytes = match.group(7)
        user_agent = match.group(9).lower()

        is_bot = bool(
            re.search(
                r"bot|crawler|spider|slurp",
                user_agent
            )
        )

        window_start = ingestion_time.replace(
            second=0,
            microsecond=0
        )

        metrics = windows[window_start]

        metrics["total_requests"] += 1

        if 200 <= status <= 299:
            metrics["successful_requests"] += 1

        if status >= 400:
            metrics["failed_requests"] += 1

        if 400 <= status <= 499:
            metrics["client_errors"] += 1

        if 500 <= status <= 599:
            metrics["server_errors"] += 1

        if is_bot:
            metrics["bot_requests"] += 1
        else:
            metrics["non_bot_requests"] += 1

        if response_bytes != "-":
            metrics["total_response_bytes"] += int(
                response_bytes
            )
            metrics["byte_count"] += 1

results = []

print("\n===== SOURCE VALIDATION SUMMARY =====")
print("Total exported records:", total)
print("Invalid log records:", invalid)
print("Metadata errors:", metadata_errors)
print("Duplicate Kafka offsets:", duplicates)

print("Valid records:", sum(
    m["total_requests"] for m in windows.values()
))

for start, m in sorted(windows.items()):

    n = m["total_requests"]

    m["error_rate"] = rounded(
        m["failed_requests"] * 100 / n
    )

    m["bot_percentage"] = rounded(
        m["bot_requests"] * 100 / n
    )

    m["requests_per_second"] = rounded(n / 60)

    m["response_volume_mb"] = (
        rounded(m["total_response_bytes"] / 1000000)
        if m["byte_count"] else None
    )

    m["avg_response_bytes"] = (
        rounded(m["total_response_bytes"] / m["byte_count"])
        if m["byte_count"] else None
    )

    if not m["byte_count"]:
        m["total_response_bytes"] = None

    m["window_start"] = start.strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    results.append(m)

    print("\n===== WINDOW =====")

    for key, value in m.items():
        print(f"{key:25}: {value}")

output = BASE_DIR / "results/expected_kpis.json"

output.write_text(json.dumps(results, indent=4))

print("\nResults saved to:", output)
