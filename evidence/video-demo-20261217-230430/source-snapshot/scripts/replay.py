import argparse
import json
import urllib.request

EVENT = {
    "event_id": "replay-demo-event-0001",
    "account_id": "ACC-REPLAY",
    "event_type": "DEPOSIT",
    "amount": "2500.00",
    "currency": "IRR",
    "event_timestamp": "2026-12-07T12:00:00+00:00",
    "metadata": {"scenario": "same-event-sent-twice"},
}


def send(url):
    data = json.dumps(EVENT).encode("utf-8")
    req = urllib.request.Request(
        url.rstrip("/") + "/events",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=40) as response:
        return json.loads(response.read().decode("utf-8"))


def main():
    parser = argparse.ArgumentParser(description="Send the exact same event twice")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    for attempt in (1, 2):
        result = send(args.base_url)
        print(
            f"delivery={attempt} event_id={result['event_id']} "
            f"partition={result['partition']} offset={result['offset']}"
        )
    print("Both Kafka records use the same event_id; each consumer DB should contain one row for it.")


if __name__ == "__main__":
    main()
