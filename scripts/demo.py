import argparse
import json
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone, timedelta
from decimal import Decimal


def post_event(base_url, payload):
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        base_url.rstrip("/") + "/events",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=40) as response:
        return json.loads(response.read().decode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Publish a banking demo batch")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--count", type=int, default=12)
    args = parser.parse_args()

    accounts = ["ACC-1001", "ACC-1002", "ACC-1003", "ACC-1004", "ACC-1005", "ACC-1006"]
    kinds = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "STATUS_CHANGE"]
    start = datetime.now(timezone.utc)

    for i in range(args.count):
        account = accounts[i % len(accounts)]
        event_type = kinds[i % len(kinds)]
        amount = "0.00" if event_type == "STATUS_CHANGE" else str(Decimal(1000 + (i * 750)))
        payload = {
            "event_id": f"demo-{uuid.uuid4().hex[:20]}",
            "account_id": account,
            "event_type": event_type,
            "amount": amount,
            "currency": "IRR",
            "event_timestamp": (start + timedelta(milliseconds=i)).isoformat(),
            "metadata": {"source": "demo.py", "sequence": i + 1},
        }
        try:
            result = post_event(args.base_url, payload)
            print(
                f"ACK event_id={result['event_id']} key={result['key']} "
                f"partition={result['partition']} offset={result['offset']}"
            )
        except urllib.error.HTTPError as exc:
            print(f"ERROR HTTP {exc.code}: {exc.read().decode(errors='replace')}")
            raise
    print(f"Finished: requested={args.count}")


if __name__ == "__main__":
    main()
