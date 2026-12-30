"""Create a local configuration once. Never overwrite existing settings."""

import argparse
import secrets
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--test", action="store_true")
args = parser.parse_args()
target = Path(".env.test" if args.test else ".env")
values = Path(".env.example").read_text().splitlines()
with target.open("x", encoding="utf-8") as out:
    for line in values:
        key, _, value = line.partition("=")
        if key.endswith("_PASSWORD"):
            line += secrets.token_hex(24)
        if args.test and key.endswith("_PORT"):
            line = f"{key}={int(value) + 1000 if key != 'SPARK_PORT' else 14040}"
        print(line, file=out)
print(f"Created {target}. Review database names and ports before first startup.")
