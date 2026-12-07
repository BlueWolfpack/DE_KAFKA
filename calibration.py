"""
calibrate_bursts.py
Listen to Wikimedia's recentchange stream for a while (default 20 min),
keep only the events your pipeline would keep, and report:
  1. volume numbers for the README (rate, by wiki, bot share, storage estimate)
  2. how many burst alerts different N-within-M rules would have fired

Usage:
    python calibrate_bursts.py                # 20 minutes
    python calibrate_bursts.py --minutes 30
    python calibrate_bursts.py --analyze-only # re-run the report on the saved CSV
"""

import argparse
import csv
import hashlib
import json
import statistics
import time
from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta

import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "WikiEdits-class-project-calibration (llp34@duke.edu)"}

KEEP_WIKIS = {"enwiki", "eswiki", "zhwiki", "dewiki", "frwiki"}
KEEP_TYPES = {"edit", "new"}
KEEP_NAMESPACE = 0

SAMPLE_FILE = "calibration_sample.csv"
FIELDS = [
    "event_time",
    "wiki",
    "change_type",
    "page_title",
    "byte_change",
    "is_bot",
    "editor_hash",
]

# Rules to compare: N edits within M minutes
N_VALUES = [3, 4, 5, 6, 8]
M_VALUES = [5, 10, 15]
COOLDOWN_MIN = 10


# ---------------------------------------------------------------- collecting
def keep(ev):
    """Same filter the producer will use."""
    return (
        ev.get("meta", {}).get("domain") != "canary"
        and ev.get("wiki") in KEEP_WIKIS
        and ev.get("type") in KEEP_TYPES
        and ev.get("namespace") == KEEP_NAMESPACE
    )


def to_row(ev):
    length = ev.get("length") or {}
    return {
        "event_time": ev["meta"]["dt"],
        "wiki": ev["wiki"],
        "change_type": ev["type"],
        "page_title": ev.get("title", ""),
        "byte_change": length.get("new", 0) - (length.get("old") or 0),
        "is_bot": bool(ev.get("bot")),
        "editor_hash": hashlib.sha256(
            (ev.get("user") or "").encode("utf-8")
        ).hexdigest()[:16],
    }


def collect(minutes):
    end = time.time() + minutes * 60
    last_id = None
    seen_total = kept = reconnects = 0
    next_report = time.time() + 60

    with open(SAMPLE_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()

        while time.time() < end:
            headers = dict(HEADERS)
            if last_id:
                headers["Last-Event-ID"] = last_id  # resume where we left off
            try:
                with requests.get(
                    URL, headers=headers, stream=True, timeout=(10, 60)
                ) as r:
                    r.raise_for_status()
                    for line in r.iter_lines(decode_unicode=True):
                        if time.time() >= end:
                            break
                        if not line:
                            continue
                        if line.startswith("id: "):
                            last_id = line[4:]
                            continue
                        if not line.startswith("data: "):
                            continue
                        try:
                            ev = json.loads(line[6:])
                        except json.JSONDecodeError:
                            continue
                        seen_total += 1
                        if keep(ev):
                            writer.writerow(to_row(ev))
                            kept += 1
                        if time.time() >= next_report:
                            left = max(0, (end - time.time()) / 60)
                            print(
                                f"  {seen_total:,} events seen, {kept:,} kept "
                                f"({left:.0f} min left)"
                            )
                            f.flush()
                            next_report += 60
            except requests.RequestException as e:
                print(f"  connection dropped ({type(e).__name__}), reconnecting...")
            if time.time() < end:
                reconnects += 1
                time.sleep(2)

    print(
        f"\nDone. {seen_total:,} events seen in total, {kept:,} kept, "
        f"{reconnects} reconnect(s). Sample saved to {SAMPLE_FILE}"
    )
    return seen_total


# ---------------------------------------------------------------- analysis
def load():
    rows = []
    with open(SAMPLE_FILE, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            r["event_time"] = datetime.fromisoformat(
                r["event_time"].replace("Z", "+00:00")
            )
            r["byte_change"] = int(r["byte_change"])
            r["is_bot"] = r["is_bot"] == "True"
            rows.append(r)
    rows.sort(key=lambda r: r["event_time"])
    return rows


def count_alerts(pages, n, m, min_editors):
    """Simulate the burst rule with a sliding window and per-page cooldown."""
    window, cooldown = timedelta(minutes=m), timedelta(minutes=COOLDOWN_MIN)
    alerts, alerted_pages = 0, set()
    for page, edits in pages.items():
        recent = deque()
        last_alert = None
        for t, editor in edits:
            recent.append((t, editor))
            while recent and t - recent[0][0] > window:
                recent.popleft()
            in_cooldown = last_alert is not None and t - last_alert < cooldown
            if (
                len(recent) >= n
                and len({e for _, e in recent}) >= min_editors
                and not in_cooldown
            ):
                alerts += 1
                alerted_pages.add(page)
                last_alert = t
    return alerts, len(alerted_pages)


def report(seen_total=None):
    rows = load()
    if not rows:
        print("No events in the sample.")
        return
    span_s = max((rows[-1]["event_time"] - rows[0]["event_time"]).total_seconds(), 1)
    span_min = span_s / 60
    n = len(rows)

    print("\n================ VOLUME (for README: data quirks, Decision 7)")
    print(f"Sample length: {span_min:.1f} min of event time")
    if seen_total:
        print(f"All wikis, all types: {seen_total / span_s:.1f} events/sec")
    print(
        f"Kept by your filter:  {n / span_s:.2f} events/sec "
        f"(~{n / span_s * 86400:,.0f} rows/day)"
    )
    print(
        "By wiki:",
        ", ".join(
            f"{w} {c} ({c / n:.0%})"
            for w, c in Counter(r["wiki"] for r in rows).most_common()
        ),
    )
    print("By type:", dict(Counter(r["change_type"] for r in rows)))
    bots = sum(r["is_bot"] for r in rows)
    print(f"Bot edits: {bots} ({bots / n:.1%})")
    bc = sorted(r["byte_change"] for r in rows)
    print(
        f"byte_change min / median / max: {bc[0]} / {statistics.median(bc)} / {bc[-1]}"
    )

    # human edits grouped by article
    pages = defaultdict(list)
    for r in rows:
        if not r["is_bot"]:
            pages[(r["wiki"], r["page_title"])].append(
                (r["event_time"], r["editor_hash"])
            )

    print("\n================ EDITS PER ARTICLE (non-bot)")
    per_page = Counter(len(v) for v in pages.values())
    print(f"{len(pages):,} distinct articles edited")
    for k in sorted(per_page)[:6]:
        print(f"  {k} edit(s): {per_page[k]:,} articles")
    busy = sorted(pages.items(), key=lambda kv: -len(kv[1]))[:5]
    print("Busiest articles:")
    for (w, title), edits in busy:
        print(
            f"  {w}:{title}  {len(edits)} edits, "
            f"{len({e for _, e in edits})} distinct editors"
        )

    print(f"\n================ BURST RULES (non-bot, {COOLDOWN_MIN}-min cooldown)")
    print("Alerts per 5 minutes is what you'd expect to see during a demo.")
    for min_editors in (1, 2):
        label = "any editors" if min_editors == 1 else "at least 2 distinct editors"
        print(f"\n-- {label}")
        print(f"{'rule':<18}{'alerts':>8}{'pages':>8}{'per 5 min':>12}")
        for m in M_VALUES:
            for nn in N_VALUES:
                alerts, npages = count_alerts(pages, nn, m, min_editors)
                print(
                    f"{nn} in {m} min".ljust(18)
                    + f"{alerts:>8}{npages:>8}{alerts / span_min * 5:>12.1f}"
                )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--minutes", type=float, default=20)
    p.add_argument("--analyze-only", action="store_true")
    args = p.parse_args()

    if args.analyze_only:
        report()
    else:
        print(
            f"Collecting for {args.minutes:g} minutes. Ctrl+C is not needed; "
            f"it stops on its own."
        )
        total = collect(args.minutes)
        report(total)
