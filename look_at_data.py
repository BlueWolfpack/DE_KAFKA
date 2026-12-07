# explore_stream.py: listen to the stream for 60s and summarize it
import json, time
from collections import Counter
import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "class-kafka-project-exploration (your_email@school.edu)"}
DURATION = 60

types, wikis, bots, missing_len = Counter(), Counter(), Counter(), 0
deltas, n, start = [], 0, time.time()

with requests.get(URL, headers=HEADERS, stream=True, timeout=30) as r:
    for line in r.iter_lines(decode_unicode=True):
        if time.time() - start > DURATION:
            break
        if not line or not line.startswith("data: "):
            continue
        ev = json.loads(line[6:])
        if ev.get("meta", {}).get("domain") == "canary":
            continue
        n += 1
        types[ev.get("type")] += 1
        wikis[ev.get("wiki")] += 1
        bots[ev.get("bot")] += 1
        length = ev.get("length") or {}
        if "new" in length:
            deltas.append(length["new"] - length.get("old", 0))
        else:
            missing_len += 1
        if n == 1:
            print("First event:\n", json.dumps(ev, indent=2)[:2000])

print(f"\n{n} events in {DURATION}s = {n/DURATION:.1f} per second")
print("By type:", types.most_common())
print("Top 10 wikis:", wikis.most_common(10))
print("Bot flag:", dict(bots))
print("Events with no length field:", missing_len)
if deltas:
    deltas.sort()
    print(
        "byte_change min / median / max:",
        deltas[0],
        deltas[len(deltas) // 2],
        deltas[-1],
    )
