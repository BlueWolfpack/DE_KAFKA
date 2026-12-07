"""
consumer_db.py - Part 3: database consumer

Consumer group `db-writer`. Reads two topics and stores every message in Postgres:
    wikiedits    -> table edits         (raw edit events)
    edit-bursts  -> table edit_bursts   (alerts from burst_detector.py)

Offsets are committed only after the rows are saved, so a crash never loses
events. Rows already stored are skipped (ON CONFLICT DO NOTHING), so
re-reading never creates duplicates.

Also applies Decision 7: once an hour, deletes raw edits older than 2 days.

Run (with Docker running and the venv active):
    python consumer_db.py
"""
import json
import os
import signal
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
EDITS_TOPIC = os.getenv("EDITS_TOPIC", "wikiedits")
BURSTS_TOPIC = os.getenv("BURSTS_TOPIC", "edit-bursts")
DATABASE_URL = os.environ["DATABASE_URL"]

BATCH_SIZE = 200          # write at most this many rows per transaction
BATCH_WAIT_S = 1.0        # ...or whatever arrived within 1 second
RETENTION = "2 days"      # Decision 7
CLEANUP_EVERY_S = 3600
STATS_EVERY_S = 30

INSERT_EDIT = """
INSERT INTO edits (event_id, event_time, wiki, change_type, page_title,
                   byte_change, is_bot, editor_hash, page_url, ingested_at)
VALUES (%(event_id)s, %(event_time)s, %(wiki)s, %(change_type)s, %(page_title)s,
        %(byte_change)s, %(is_bot)s, %(editor_hash)s, %(page_url)s, %(ingested_at)s)
ON CONFLICT (event_id) DO NOTHING
"""

INSERT_BURST = """
INSERT INTO edit_bursts (alert_id, wiki, page_title, edit_count, distinct_editors,
                         window_minutes, first_edit_at, detected_at, page_url)
VALUES (%(alert_id)s, %(wiki)s, %(page_title)s, %(edit_count)s, %(distinct_editors)s,
        %(window_minutes)s, %(first_edit_at)s, %(detected_at)s, %(page_url)s)
ON CONFLICT (alert_id) DO NOTHING
"""


def connect_db():
    while True:
        try:
            # autocommit=True: each "with conn.transaction()" block commits on its own
            conn = psycopg.connect(DATABASE_URL, connect_timeout=10, autocommit=True)
            print("Connected to the database.")
            return conn
        except psycopg.OperationalError as e:
            print(f"  database not reachable ({e.__class__.__name__}); retrying in 5s")
            time.sleep(5)


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False
        print("\nStopping...")

    signal.signal(signal.SIGINT, stop)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "db-writer",            # its own consumer group
        "auto.offset.reset": "earliest",    # first run: start from the oldest message
        "enable.auto.commit": False,        # commit only after the DB write succeeds
    })
    consumer.subscribe([EDITS_TOPIC, BURSTS_TOPIC])

    conn = connect_db()
    saved_edits = saved_bursts = 0
    next_stats = time.time() + STATS_EVERY_S
    next_cleanup = time.time()             # run once at start, then hourly
    print(f"Consuming {EDITS_TOPIC} and {BURSTS_TOPIC} as group 'db-writer'. Ctrl+C to stop.")

    while running:
        msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=BATCH_WAIT_S)
        edits, bursts = [], []
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    print(f"  kafka error: {m.error()}")
                continue
            try:
                row = json.loads(m.value())
            except (TypeError, json.JSONDecodeError):
                print("  skipped a message that is not valid JSON")
                continue
            if m.topic() == EDITS_TOPIC:
                # stamp with this computer's clock (synced to internet time);
                # the Docker VM's clock can drift, which made lag look negative
                row["ingested_at"] = datetime.now(timezone.utc)
                edits.append(row)
            else:
                bursts.append(row)

        if edits or bursts:
            try:
                with conn.transaction():
                    with conn.cursor() as cur:
                        if edits:
                            cur.executemany(INSERT_EDIT, edits)
                        if bursts:
                            cur.executemany(INSERT_BURST, bursts)
                consumer.commit(asynchronous=False)   # only now mark them as done
                saved_edits += len(edits)
                saved_bursts += len(bursts)
            except psycopg.OperationalError as e:
                # Lost the database: don't commit offsets; re-read this batch later.
                print(f"  database error ({e.__class__.__name__}); reconnecting")
                try:
                    conn.close()
                except Exception:
                    pass
                conn = connect_db()
                for p in consumer.assignment():
                    pos = consumer.committed([p])[0]
                    if pos.offset >= 0:
                        consumer.seek(pos)

        if time.time() >= next_cleanup:
            try:
                with conn.transaction():
                    deleted = conn.execute(
                        f"DELETE FROM edits WHERE event_time < now() - interval '{RETENTION}'"
                    ).rowcount
                if deleted:
                    print(f"  cleanup: deleted {deleted:,} edits older than {RETENTION}")
            except psycopg.Error as e:
                print(f"  cleanup failed: {e}")
            next_cleanup = time.time() + CLEANUP_EVERY_S

        if time.time() >= next_stats:
            total = conn.execute("SELECT count(*) FROM edits").fetchone()[0]
            print(f"saved this run: {saved_edits:,} edits, {saved_bursts} alerts | "
                  f"rows in edits table: {total:,}")
            next_stats = time.time() + STATS_EVERY_S

    consumer.close()
    conn.close()
    print("Consumer stopped.")


if __name__ == "__main__":
    main()
