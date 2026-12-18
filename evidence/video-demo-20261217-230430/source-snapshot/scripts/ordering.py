import argparse
import json
import urllib.request
from datetime import datetime, timezone, timedelta


def send(base_url, payload):
    req = urllib.request.Request(
        base_url.rstrip("/") + "/events",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=40) as response:
        return json.loads(response.read().decode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Interleave events for two account keys")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    start = datetime.now(timezone.utc)
    for i in range(1, 6):
        for account in ("ACC-ORDER-A", "ACC-ORDER-B"):
            payload = {
                "event_id": f"order-{account[-1]}-{i:02d}-event",
                "account_id": account,
                "event_type": "DEPOSIT" if i % 2 else "WITHDRAWAL",
                "amount": str(100 * i),
                "currency": "IRR",
                "event_timestamp": (start + timedelta(seconds=i)).isoformat(),
                "metadata": {"sequence_for_account": i},
            }
            result = send(args.base_url, payload)
            print(
                f"account={account} sequence={i} partition={result['partition']} "
                f"offset={result['offset']} event_id={result['event_id']}"
            )


if __name__ == "__main__":
    main()
