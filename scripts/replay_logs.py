import time
import argparse
from pathlib import Path

BASE_DIR = Path.home() / "web-log-pipeline"

parser = argparse.ArgumentParser(
    description="Simulate live web server traffic"
)

parser.add_argument(
    "--source",
    default=str(BASE_DIR / "dataset/sample_access.log")
)

parser.add_argument(
    "--rate",
    type=int,
    default=100
)

parser.add_argument(
    "--limit",
    type=int,
    default=1000
)

args = parser.parse_args()

if args.rate <= 0 or args.limit <= 0:
    parser.error("Rate and limit must be positive")

target = BASE_DIR / "logs/live_access.log"
target.parent.mkdir(parents=True, exist_ok=True)

count = 0

print("Starting log replay...")
print(f"Source: {args.source}")
print(f"Target: {target}")
print(f"Rate: {args.rate} records/sec")

try:
    with open(args.source, "r", encoding="utf-8",
              errors="replace") as source, \
         open(target, "a", encoding="utf-8") as output:

        for line in source:
            output.write(line)
            output.flush()

            count += 1

            if count % args.rate == 0:
                print(f"Records generated: {count}")

            if count >= args.limit:
                break

            time.sleep(1 / args.rate)

except KeyboardInterrupt:
    print("\nReplay stopped by user.")

print(f"Total records generated: {count}")
