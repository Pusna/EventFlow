from __future__ import annotations

import os
import sys

import requests

MOTO_URL = os.environ.get("MOTO_URL", "http://localhost:5000")


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    data = requests.get(f"{MOTO_URL}/moto-api/data.json", timeout=10).json()
    messages = data.get("ses", {}).get("Message", [])
    print(f"Листів у SES (moto): {len(messages)}")
    for m in messages:
        print("-" * 60)
        print(f"From:    {m['source']}")
        print(f"To:      {', '.join(m['destinations'].get('ToAddresses', []))}")
        print(f"Subject: {m['subject']}")
        print(m["body"])


if __name__ == "__main__":
    main()
