"""
producer.py - Part 1: source and producer

Reads Wikimedia's live `recentchange` stream, keeps only article edits on
five Wikipedias, and writes each one to the Kafka topic `wikiedits`.

Run (with Docker running and the venv active):
    python producer.py

Stops with Ctrl+C. Reconnects on its own when Wikimedia drops the
connection (it does so about every 15 minutes).
"""
import hashlib
import json
import os
import signal
import time

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
USER_AGENT = os.getenv("WIKIMEDIA_USER_AGENT", "WikiEdits-class-project")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("EDITS_TOPIC", "wikiedits")

# Decision 1: scope
KEEP_WIKIS = {"enwiki", "eswiki", "zhwiki", "dewiki", "frwiki"}
KEEP_TYPES = {"edit", "new"}
KEEP_NAMESPACE = 0  # articles only

STATS_EVERY_S = 30


def keep(ev: dict) -> bool:
    """Decision 1: drop canary test events and everything outside our scope."""
    return (
        ev.get("meta", {}).get("domain") != "canary"
        and ev.get("wiki") in KEEP_WIKIS
        and ev.get("type") in KEEP_TYPES
        and ev.get("namespace") == KEEP_NAMESPACE
    )


def to_event(ev: dict) -> dict:
    """Decision 2: turn a raw Wikimedia event into our 9-field event."""
    length = ev.get("length") or {}
    user = ev.get("user") or ""
    return {
        "event_id": ev["meta"]["id"],                      # Decision 3
        "event_time": ev["meta"]["dt"],                    # Decision 4
        "wiki": ev["wiki"],
        "change_type": ev["type"],
        "page_title": ev.get("title", ""),
        # new pages have no old length, so the change is the whole page
        "byte_change": int(length.get("new") or 0) - int(length.get("old") or 0),
        "is_bot": bool(ev.get("bot")),
        # only a hash: lets us count distinct editors without storing names/IPs
        "editor_hash": hashlib.sha256(user.encode("utf-8")).hexdigest()[:16],
        "page_url": ev.get("meta", {}).get("uri"),
    }


def message_key(event: dict) -> str:
    """Decision 6: all edits to one article go to the same partition, in order."""
    return f"{event['wiki']}:{event['page_title']}"


class Stats:
    def __init__(self):
        self.seen = self.sent = self.delivered = self.failed = self.reconnects = 0
        self.started = time.time()

    def line(self):
        mins = (time.time() - self.started) / 60
        return (f"[{mins:5.1f} min] seen {self.seen:,} | sent {self.sent:,} | "
                f"delivered {self.delivered:,} | failed {self.failed} | "
                f"reconnects {self.reconnects}")


def main():
    stats = Stats()
    running = True

    def stop(*_):
        nonlocal running
        running = False
        print("\nStopping... (finishing messages already sent)")

    signal.signal(signal.SIGINT, stop)

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",                 # wait until Kafka has stored the message
        "enable.idempotence": True,    # no duplicates from internal retries
        "linger.ms": 50,               # batch messages for up to 50 ms
        "client.id": "wikiedits-producer",
    })

    def on_delivery(err, msg):
        if err is None:
            stats.delivered += 1
        else:
            stats.failed += 1
            print(f"  delivery failed: {err}")

    last_id = None          # SSE id, used to resume after a dropped connection
    backoff = 2
    next_stats = time.time() + STATS_EVERY_S
    print(f"Producing to topic '{TOPIC}' on {BOOTSTRAP}. Press Ctrl+C to stop.")

    while running:
        headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
        if last_id:
            headers["Last-Event-ID"] = last_id
        try:
            with requests.get(STREAM_URL, headers=headers, stream=True,
                              timeout=(10, 60)) as r:
                r.raise_for_status()
                backoff = 2
                for line in r.iter_lines(decode_unicode=True):
                    if not running:
                        break
                    if line and line.startswith("id: "):
                        last_id = line[4:]
                    elif line and line.startswith("data: "):
                        try:
                            raw = json.loads(line[6:])
                        except json.JSONDecodeError:
                            continue
                        stats.seen += 1
                        if not keep(raw):
                            continue
                        event = to_event(raw)
                        while True:
                            try:
                                producer.produce(
                                    TOPIC,
                                    key=message_key(event).encode("utf-8"),
                                    value=json.dumps(event).encode("utf-8"),
                                    on_delivery=on_delivery,
                                )
                                break
                            except BufferError:   # local queue full: wait a moment
                                producer.poll(0.5)
                        stats.sent += 1

                    producer.poll(0)              # run delivery callbacks
                    if time.time() >= next_stats:
                        print(stats.line())
                        next_stats += STATS_EVERY_S
        except requests.RequestException as e:
            if running:
                stats.reconnects += 1
                print(f"  stream dropped ({type(e).__name__}); reconnecting in {backoff}s")
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)

    producer.flush(10)
    print(stats.line())
    print("Producer stopped.")


if __name__ == "__main__":
    main()
