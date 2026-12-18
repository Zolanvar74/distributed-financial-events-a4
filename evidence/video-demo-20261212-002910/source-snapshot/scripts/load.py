import argparse
import json
import random
import time
import urllib.request
import uuid
from datetime import datetime, timezone


def send(base_url, payload):
    req = urllib.request.Request(
        base_url.rstrip("/") + "/events",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=45) as response:
        return json.loads(response.read().decode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Generate sustained load for failure experiments")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--count", type=int, default=300)
    parser.add_argument("--interval", type=float, default=0.1)
    parser.add_argument("--retries", type=int, default=8)
    args = parser.parse_args()

    acknowledged = 0
    failed = 0
    for i in range(args.count):
        event_id = "load-" + uuid.uuid4().hex
        payload = {
            "event_id": event_id,
            "account_id": f"ACC-LOAD-{(i % 6) + 1}",
            "event_type": random.choice(["DEPOSIT", "WITHDRAWAL", "TRANSFER"]),
            "amount": str(random.choice([500, 1200, 2500, 6000, 12000])),
            "currency": "IRR",
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "metadata": {"load_sequence": i + 1},
        }
        for attempt in range(1, args.retries + 1):
            try:
                result = send(args.base_url, payload)
                acknowledged += 1
                print(
                    f"ACK {acknowledged}/{args.count} event_id={event_id} "
                    f"partition={result['partition']} offset={result['offset']}"
                )
                break
            except Exception as exc:
                if attempt == args.retries:
                    failed += 1
                    print(f"FAILED event_id={event_id} error={exc}")
                else:
                    print(f"RETRY event_id={event_id} attempt={attempt} error={exc}")
                    time.sleep(min(2 * attempt, 10))
        time.sleep(args.interval)

    print(f"LOAD_FINISHED acknowledged={acknowledged} failed={failed} requested={args.count}")


if __name__ == "__main__":
    main()
