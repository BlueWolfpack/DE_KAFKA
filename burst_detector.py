"""
burst_detector.py - Part 4: stream processing

Consumer group `burst-detector`. Reads `wikiedits` and watches each article.
When one article gets BURST_MIN_EDITS or more non-bot edits inside a sliding
BURST_WINDOW_MIN-minute window, from at least BURST_MIN_EDITORS distinct
editors, it publishes an alert to the `edit-bursts` topic. After an alert the
article is quiet for COOLDOWN_MIN minutes so one burst gives one alert.

consumer_db.py stores the alerts in the `edit_bursts` table.

Decision 8 (calibrated on a 20-minute sample: about 1.3 alerts per 5 minutes).

Run (with Docker running and the venv active):
    python burst_detector.py
"""
import hashlib
import json
import os
import signal
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaError, Producer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
EDITS_TOPIC = os.getenv("EDITS_TOPIC", "wikiedits")
BURSTS_TOPIC = os.getenv("BURSTS_TOPIC", "edit-bursts")

BURST_MIN_EDITS = int(os.getenv("BURST_MIN_EDITS", 5))
BURST_WINDOW_MIN = int(os.getenv("BURST_WINDOW_MIN", 10))
BURST_MIN_EDITORS = int(os.getenv("BURST_MIN_EDITORS", 2))
COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", 10))

WINDOW = timedelta(minutes=BURST_WINDOW_MIN)
COOLDOWN = timedelta(minutes=COOLDOWN_MIN)
STATS_EVERY_S = 30
PRUNE_EVERY_S = 60


def parse_time(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class BurstDetector:
    """Keeps a sliding window of recent human edits for every article."""

    def __init__(self):
        self.recent = defaultdict(deque)   # (wiki, title) -> deque[(time, editor_hash)]
        self.last_alert = {}               # (wiki, title) -> time of last alert
        self.urls = {}                     # (wiki, title) -> page_url

    def add(self, event: dict):
        """Add one edit. Returns an alert dict if this edit completes a burst."""
        if event.get("is_bot"):
            return None                    # bots don't count toward bursts
        page = (event["wiki"], event["page_title"])
        t = parse_time(event["event_time"])
        window = self.recent[page]
        window.append((t, event["editor_hash"]))
        self.urls[page] = event.get("page_url")
        while window and t - window[0][0] > WINDOW:
            window.popleft()               # drop edits older than the window

        editors = {e for _, e in window}
        last = self.last_alert.get(page)
        in_cooldown = last is not None and t - last < COOLDOWN
        if len(window) >= BURST_MIN_EDITS and len(editors) >= BURST_MIN_EDITORS and not in_cooldown:
            self.last_alert[page] = t
            first = window[0][0]
            return {
                # same burst always gets the same id, so a replay can't duplicate it
                "alert_id": hashlib.sha256(f"{page[0]}:{page[1]}:{iso(first)}".encode()).hexdigest()[:24],
                "wiki": page[0],
                "page_title": page[1],
                "edit_count": len(window),
                "distinct_editors": len(editors),
                "window_minutes": BURST_WINDOW_MIN,
                "first_edit_at": iso(first),
                "detected_at": iso(datetime.now(timezone.utc)),
                "page_url": self.urls.get(page),
            }
        return None

    def prune(self, now: datetime):
        """Forget articles with no recent activity so memory stays small."""
        for page in list(self.recent):
            w = self.recent[page]
            if not w or now - w[-1][0] > WINDOW:
                del self.recent[page]
        for page in list(self.last_alert):
            if now - self.last_alert[page] > COOLDOWN:
                del self.last_alert[page]
        for page in list(self.urls):
            if page not in self.recent:
                del self.urls[page]


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False
        print("\nStopping...")

    signal.signal(signal.SIGINT, stop)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "burst-detector",       # separate group: gets its own copy of every edit
        "auto.offset.reset": "latest",      # first run: only watch edits from now on
    })
    consumer.subscribe([EDITS_TOPIC])
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})

    detector = BurstDetector()
    processed = alerts = 0
    next_stats = time.time() + STATS_EVERY_S
    next_prune = time.time() + PRUNE_EVERY_S
    print(f"Watching '{EDITS_TOPIC}' for bursts: {BURST_MIN_EDITS}+ edits in "
          f"{BURST_WINDOW_MIN} min, {BURST_MIN_EDITORS}+ editors, {COOLDOWN_MIN}-min cooldown. "
          f"Alerts go to '{BURSTS_TOPIC}'. Ctrl+C to stop.")

    while running:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"  kafka error: {msg.error()}")
            else:
                try:
                    event = json.loads(msg.value())
                    alert = detector.add(event)
                except (KeyError, ValueError, TypeError):
                    alert = None           # skip malformed messages
                processed += 1
                if alert:
                    producer.produce(
                        BURSTS_TOPIC,
                        key=f"{alert['wiki']}:{alert['page_title']}".encode("utf-8"),
                        value=json.dumps(alert).encode("utf-8"),
                    )
                    alerts += 1
                    print(f"  BURST {alert['wiki']}: {alert['page_title']} "
                          f"({alert['edit_count']} edits, {alert['distinct_editors']} editors)")
        producer.poll(0)

        if time.time() >= next_prune:
            detector.prune(datetime.now(timezone.utc))
            next_prune = time.time() + PRUNE_EVERY_S
        if time.time() >= next_stats:
            print(f"processed {processed:,} edits | tracking {len(detector.recent):,} articles | "
                  f"alerts sent {alerts}")
            next_stats = time.time() + STATS_EVERY_S

    producer.flush(10)
    consumer.close()
    print("Burst detector stopped.")


if __name__ == "__main__":
    main()
