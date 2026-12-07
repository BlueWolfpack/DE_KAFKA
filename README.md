# WikiEdits: Live Wikipedia Edit Pipeline

[Live dashboard](https://dekafka-mac6ewnjzd8u2ryujpxwph.streamlit.app/)

> Status: complete. All five required parts run end to end: live Wikipedia edits flow through Kafka into Postgres (Supabase), a stream processor detects edit bursts, and a deployed Streamlit dashboard shows both live. Sections [2](#2-data-source)–[4](#4-design-decisions) record the data source and design decisions, made using a 20-minute calibration sample of the live stream (`calibration.py`); sections [5](#5-system-architecture)–[10](#10-repository-layout) describe the system that was built.

## 1. Story

For this project, I am interested in bursts of edits for pages on Wikipedia. A sudden cluster of edits to one article from several people often signals breaking news or an edit war. This pipeline detects those bursts as they happen across five language Wikipedias (English, Spanish, Chinese, German, and French).

## 2. Data source

**Wikimedia EventStreams, `recentchange` stream**

- Endpoint: `https://stream.wikimedia.org/v2/stream/recentchange`
- Format: Server-Sent Events (SSE) over HTTP. Each message is one JSON object describing one change on any public Wikimedia wiki (Wikipedia in every language, Wikidata, Commons, Wiktionary, and others).
- Access: public, no API key, no account.
- Kind of source (per the assignment table): **real and live.**

### How the stream behaves (things the producer must handle)

| Behavior | What it means for the producer |
|---|---|
| The server closes every connection after about 15 minutes | The producer must reconnect automatically, or it will stop and break the "5 minutes untouched" rule during a long demo |
| Events carry an id usable as `Last-Event-ID` | After reconnecting, resume from the last id so no events are skipped or repeated |
| Test ("canary") events are sent several times an hour with `meta.domain == "canary"` | Drop these before sending to Kafka |
| No server-side filtering | All filtering (which wikis, which change types) happens in the producer |
| Wikimedia asks clients to identify themselves | Send a descriptive `User-Agent` header (project name + contact email) |
| Volume is high (measured: 39.7 events/sec across all wikis) | Filter in the producer (see [Decision 1](#decision-1)); after filtering, 2.68 events/sec remain |

---

## 3. What an event looks like

One raw event, simplified (values illustrative):

```json
{
  "meta": {
    "id": "aca35395-5e5a-4a40-8f09-1fdf82deb483",
    "dt": "2026-12-07T17:14:58Z",
    "domain": "en.wikipedia.org",
    "uri": "https://en.wikipedia.org/wiki/Example"
  },
  "id": 1749989023,
  "type": "edit",
  "namespace": 0,
  "title": "Example",
  "comment": "fix typo",
  "timestamp": 1765127698,
  "user": "SomeEditor",
  "bot": false,
  "minor": true,
  "length": { "old": 15230, "new": 15228 },
  "revision": { "old": 1200000001, "new": 1200000002 },
  "server_name": "en.wikipedia.org",
  "wiki": "enwiki"
}
```

### Field guide

| Field | Type | Meaning | Use in this project |
|---|---|---|---|
| `meta.id` | string (UUID) | Unique id of the event across the whole stream | **Unique id** (`event_id`) |
| `meta.dt` | string (ISO 8601, UTC) | When the event was produced | **Timestamp** (`event_time`) |
| `meta.domain` | string | Site the change happened on | Used to drop `canary` events |
| `id` | integer | Recent-changes id **within one wiki** | Not globally unique (two wikis can share the same number) |
| `type` | string | `edit`, `new` (page created), `log` (delete, block, move, upload…), `categorize`, `external` | **Category field** |
| `namespace` | integer | 0 = article, 1 = talk, 2 = user page, 4 = project, 14 = category… | Filter to articles, or use as a category |
| `title` | string | Page title | Hot-page detection |
| `comment` | string | Editor's summary | Display only (free text) |
| `timestamp` | integer (Unix seconds) | Time of the change | Alternative timestamp |
| `user` | string | Username, or an IP address for logged-out editors | Anonymous vs. registered edits |
| `bot` | boolean | Made by a flagged bot account | **Category field** |
| `minor` | boolean | Editor marked it minor | Optional |
| `length.old` / `length.new` | integer (bytes) | Page size before and after | **Numeric field:** `byte_change = new − old` |
| `revision.old` / `revision.new` | integer | Revision ids | Optional (diff links) |
| `server_name` | string | e.g. `en.wikipedia.org` | Human-readable wiki name |
| `wiki` | string | e.g. `enwiki`, `wikidatawiki`, `commonswiki` | **Category field** |
| `log_type`, `log_action` | string | Only on `type = log` events | Optional |

### Data quirks to plan for

- **Fields that are sometimes missing.** `length` and `revision` appear only on `edit` and `new` events. `minor` is absent on some types. `log_*` fields appear only on `log` events. For page creations, `length.old` is absent, so the "change" is the whole page size.
- **Wiki-local ids.** The top-level `id` repeats across wikis, so it can't be the primary key on its own.
- **Skewed volume.** In a 20-minute sample, the full stream averaged 39.7 events/sec; after the filter (5 Wikipedias, `edit`/`new`, articles only) 2.68 events/sec remained (about 231,000 rows/day). English dominates: enwiki 72%, frwiki 12%, eswiki 7%, dewiki 6%, zhwiki 2%.
- **Bots and edit types.** 32% of kept edits were made by bots. 97% were `edit` events and 3% were `new` pages.
- **Edit sizes.** `byte_change` ranged from about −50,000 to +50,000 bytes, with a median of +53 bytes: most edits are small additions.
- **Anonymous users.** For logged-out editors, `user` holds an IP address. The pipeline never stores names or IPs, only a hash (`editor_hash`) used to count distinct editors.
- **Two clocks.** `meta.dt` is the event time. The time the consumer writes the row is a different time. Storing both lets the dashboard show pipeline lag.

- **Dropped connections.** During the sample the stream dropped twice and the client resumed with `Last-Event-ID`, so reconnect handling is required in the producer.

---

## 4. Design decisions

These decisions were made before building, using a 20-minute calibration sample of the live stream (`calibration.py`).

| # | Decision | Choice |
|---|---|---|
| <a id="decision-1"></a>1 | Scope | English, Spanish, Chinese, German and French Wikipedia; `edit` and `new` events on articles only (namespace 0) |
| <a id="decision-2"></a>2 | Event fields | `event_id`, `event_time`, `wiki`, `change_type`, `page_title`, `byte_change`, `is_bot`, `editor_hash`, `page_url`; database adds `ingested_at` |
| <a id="decision-3"></a>3 | Unique id | `meta.id` (UUID from Wikimedia), stored as `event_id` |
| <a id="decision-4"></a>4 | Timestamp | `meta.dt` as `event_time`; storage consumer adds `ingested_at` to measure lag |
| <a id="decision-5"></a>5 | Topic name / partitions | Main topic `wikiedits`, 3 partitions; derived topic `edit-bursts` |
| <a id="decision-6"></a>6 | Message key + justification | `wiki:page_title`, so each article's edits arrive in order at the burst consumer, and same-named articles in different languages stay separate |
| <a id="decision-7"></a>7 | Rate control | Send every event that passes the filter; delete raw edits older than 2 days, keep alerts permanently |
| <a id="decision-8"></a>8 | Derived result | Edit-burst alert: 5+ non-bot edits to one article within a sliding 10-minute window, from 2+ distinct editors, 10-minute cooldown (about 1.3 alerts per 5 minutes in calibration) |
| <a id="decision-9"></a>9 | Database | Postgres in Docker for local development; Supabase for the deployed dashboard, switched with `DATABASE_URL` |

**Message key justification:** `wiki:page_title` is used because every edit to a given article lands in the same partition in order. This means the burst detector can see a given article's complete edit sequence. Additionally, including the `wiki` keeps same-named articles in different languages separate.

<details>
<summary><b>Design decisions (details)</b>: click to expand</summary>

### Decision 1: scope

I work on a subset of Wikipedia articles, chosen by language: English, Spanish, Chinese (`zhwiki`), German, and French. This gives reasonable data without too much noise, and without filling the database too fast (important because a free database has storage limits). Only `edit` and `new` events on articles (`namespace == 0`) are kept.

### Decision 2: event schema

| Field | From raw field | Role |
|---|---|---|
| `event_id` | `meta.id` | unique id |
| `event_time` | `meta.dt` | timestamp |
| `wiki` | `wiki` | category |
| `change_type` | `type` | category |
| `byte_change` | `length.new − length.old` | numeric |
| `page_title` | `title` | |
| `is_bot` | `bot` | |
| `editor_hash` | hash of `user` | |
| `page_url` | `meta.uri` | |

Revision numbers are not kept, only the change in byte length (for new pages, the full page size). I decided not to store `user` or `is_anonymous`; instead, a hash is used to count how many different editors are changing a page. Bots are still measured to see how much editing is done by hand versus by bots, since an increase in by-hand edits could indicate that something more important to people is happening. 

`ingested_at` is a column that is added when the row is saved.

### Decision 3: unique id

The unique id for every event is derived from Wikimedia's `meta.id` because it stays the same even if an event is resent, so duplicates are easily skippable.

### Decision 4: timestamps

`meta.dt` is the event time. The storage consumer adds `ingested_at`, which shows both when an edit happened and the pipeline's lag.

### Decision 5: topics

The main topic is `wikiedits` with 3 partitions. The derived topic is `edit-bursts` (for alerts). 

> Possible extension: a bot-activity-spike alert.

### Decision 6: message key

The message key is `wiki:page_title`, as justified [above](#4-design-decisions). Keying by `wiki` alone would have suited per-wiki totals but would have put most traffic (English) on one partition; keying by article spreads the load and keeps each article's edits in order.

### Decision 7: rate control

Every event that passes the filter is sent. Nothing is sampled or throttled, so no edit spikes are missed. Raw edits older than 2 days are deleted, and alerts are kept permanently since they are tiny. At the measured 2.68 events/sec, 2 days is about 460,000 rows, roughly 150 MB including indexes, which fits a free hosted database.

### Decision 8: derived result (Part 4)

**An edit-burst alert:** 2 or more distinct users (non-bots), collectively making 5 or more edits to the same article within a sliding 10-minute window. 

There is a 10-minute cooldown per article to reduce excessive alerts.

**Calibration (20-minute sample):** this rule fired 5 alerts, about 1.3 per 5 minutes, which flags unusual activity without constant alerts.

The 2-editor condition matters a lot. Without it, the alert goes out 19 times instead of 5 during the calibration run. The sample shows why: two of the busiest articles had 8 edits from a single editor. That's one person saving repeatedly, not a burst.

**Alert message format:**

```json
{
    "alert_id": "...", "wiki": "enwiki", "page_title": "Some Breaking Story", "edit_count": 6, "distinct_editors": 4, "window_minutes": 10, "first_edit_at": "2026-12-07T18:02:11Z", "detected_at": "2026-12-07T18:09:40Z"
}
```

### Decision 9: database

Postgres in Docker for local development, and Supabase for the deployed dashboard, switched with `DATABASE_URL`.

</details>

## 5. System architecture

```mermaid
flowchart TD
    W["Wikimedia EventStreams<br/>recentchange (SSE)"] --> P["producer.py<br/>filter + reshape<br/>key = wiki:page_title"]
    P --> T1[("Kafka topic<br/>wikiedits<br/>3 partitions")]
    T1 -->|"group: db-writer"| C["consumer_db.py"]
    T1 -->|"group: burst-detector"| B["burst_detector.py<br/>sliding 10-min window"]
    B --> T2[("Kafka topic<br/>edit-bursts<br/>3 partitions")]
    T2 -->|"group: db-writer"| C
    C --> DB[("Postgres / Supabase<br/>tables: edits, edit_bursts")]
    DB --> D["dashboard.py<br/>Streamlit, refreshes every 10 s"]
```

How data moves:

1. **`producer.py`** 

   1. reads the live stream (Wikimedia)
   2. drops everything outside the scope ([Decision 1](#decision-1))
   3. turns each raw event into the 9-field event ([Decision 2](#decision-2))
   4. writes to the `wikiedits` topic with the key `wiki:page_title` ([Decision 6](#decision-6))
   5. reconnects with `Last-Event-ID` when Wikimedia drops the connection
2. **`consumer_db.py`** 
   1. runs in consumer group **`db-writer`**
   2. reads `wikiedits` and `edit-bursts` and inserts rows into `edits` and `edit_bursts` 
   3. Kafka offsets are committed only after the rows are saved
   4. `ON CONFLICT DO NOTHING` on the primary key means re-reading never creates duplicates
   5. once an hour it deletes raw edits older than 2 days ([Decision 7](#decision-7))
3. **`burst_detector.py`** 
   1. runs in its own consumer group, **`burst-detector`**, so it gets a full copy of every edit without taking anything from `db-writer`
      > This is the consumer-group idea from class: two groups read the same topic independently, each with its own offsets. 
   2. keeps a sliding 10-minute window of human edits per article 
   3. publishes an alert to `edit-bursts` when the rule in [Decision 8](#decision-8) is met
4. **`dashboard.py`** 
   1. reads the two tables and refreshes itself every 10 seconds

**Infrastructure (`docker-compose.yml`):** 
- Kafka 4.0 in KRaft mode (no ZooKeeper)
- a one-off job that creates both topics with 3 partitions
- Kafka UI at `localhost:8080`
- Postgres 16 for local development

The deployed dashboard reads from a hosted Supabase Postgres database instead (same code, only `DATABASE_URL` changes).

## 6. How to run

**Requirements:** Docker Desktop, Python 3.10–3.14 (3.15 is not supported by `confluent-kafka`).

```bash
# 1. Python environment
py -3.14 -m venv .venv                 # macOS/Linux: python3 -m venv .venv
source .venv/Scripts/activate          # PowerShell: .venv\Scripts\Activate.ps1 ; macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

# 2. Settings
cp .env.example .env                   # then set WIKIMEDIA_USER_AGENT (and DATABASE_URL for Supabase)

# 3. Kafka, Kafka UI and Postgres (also creates the topics and tables)
docker compose up -d

# 4. The pipeline: one terminal each, venv active
python producer.py
python consumer_db.py
python burst_detector.py
streamlit run dashboard.py             # http://localhost:8501
```

Each process starts with one command and runs without being touched. Stop any of them with Ctrl+C; stop the infrastructure with `docker compose down` (`down -v` also deletes the data).

**Deployed version.** The dashboard is deployed on *Streamlit Community Cloud* from this repository, with `DATABASE_URL` (the Supabase session-pooler connection string) stored in the app's secrets. The producer and consumers run on my computer and write to Supabase. **The dashboard shows new data only while the pipeline is running**; when it is stopped, the dashboard still loads and shows the most recent data.

## 7. Database schema

Defined in `sql/schema.sql` (run automatically by the local Postgres container, and once against Supabase).

**`edits`**: one row per kept edit (Part 3)

| Column | Type | Notes |
|---|---|---|
| `event_id` | text, primary key | `meta.id` from Wikimedia; makes inserts idempotent |
| `event_time` | timestamptz | `meta.dt`, when the edit happened |
| `wiki` | text | `enwiki`, `frwiki`, `eswiki`, `dewiki`, `zhwiki` |
| `change_type` | text | `edit` or `new` |
| `page_title` | text | article title |
| `byte_change` | integer | `length.new − length.old` (full size for new pages) |
| `is_bot` | boolean | edit made by a flagged bot account |
| `editor_hash` | text | hash of the username; names and IPs are never stored |
| `page_url` | text | link to the article |
| `ingested_at` | timestamptz | when the row was saved; `ingested_at − event_time` is the pipeline lag |

**`edit_bursts`**: one row per burst alert (Part 4)

| Column | Type | Notes |
|---|---|---|
| `alert_id` | text, primary key | hash of article + first edit time, so a replay cannot duplicate an alert |
| `wiki`, `page_title` | text | the article |
| `edit_count`, `distinct_editors` | integer | size of the burst |
| `window_minutes` | integer | 10 |
| `first_edit_at`, `detected_at` | timestamptz | when the burst started and when it was flagged |
| `page_url` | text | link to the article |

## 8. Dashboard

[Open the live dashboard](https://dekafka-mac6ewnjzd8u2ryujpxwph.streamlit.app/). It refreshes every 10 seconds with no manual reload. All times are UTC.

**Summary numbers:** edits in the last 10 minutes, edits per minute, bot share in the last hour, bursts in the last 24 hours, and median pipeline lag.

**Charts:**

1. **Edits per minute, by language** (last hour): how busy each Wikipedia is right now.
2. **Share of human vs. bot edits** (last hour): the proportion of each wiki's edits made by bots.
3. **Most-edited articles** (last 30 minutes, human edits): where editors are concentrating.
4. **Bursts over time** (last 24 hours): one dot per burst, colored by language, larger dots for more edits; overlapping dots stack upward.

**Derived result (Part 4):** the bursts chart and a "Latest burst alerts" table with a link to each article.

**Design choices.** Colors come from the colorblind-safe Okabe-Ito palette, and each language keeps the same color in every chart. Human vs. bot uses dark gray and light sand, which differ in lightness (about 5:1 contrast) so they are distinguishable with any type of color vision.

## 9. Outcome

The pipeline ran end to end: Wikipedia edits appear on the deployed dashboard within seconds, and the `edits` row count grows continuously while the producer runs.

- **Volume.** The full stream averaged 39.7 events/sec; after filtering, 2.68 kept edits/sec (about 160 per minute). English Wikipedia produced 72% of kept edits.
- **Bots.** About a third of article edits (32% in calibration) came from bots, with large differences between languages (visible in chart 2 of the [dashboard](#8-dashboard)).
- **Bursts.** The burst rule fired about once every few minutes, matching calibration (1.3 per 5 minutes). In the first 30 minutes on Supabase it flagged 4 bursts across three languages, for example *Ice hockey in Canada* (English, 5 edits from 3 editors), *Partido Comunista de Ucrania* (Spanish), *Friedrich Nietzsche* (English) and *Alexander Peiper* (German).
- **The 2-editor condition matters.** Without it, the same rule fired almost 4 times as often (19 vs. 5 alerts in calibration), mostly one person saving an article repeatedly.
- **Reliability.** Wikimedia drops long connections (twice in the 20-minute calibration run); the client reconnects and resumes with `Last-Event-ID`, and the producer uses the same logic. Because offsets are committed only after the database write and inserts are idempotent, a restarted consumer neither loses nor duplicates rows.

Screenshots:

![Summary numbers and charts](screenshots/dashboard_top.png)
![Burst timeline and alerts](screenshots/dashboard_bursts.png)
*note:* It was 3-4 am in China at the time this dashboard was up, so it is not surprising that there were no bursts.

## 10. Repository layout

| File | Purpose |
|---|---|
| `producer.py` | Part 1: Wikimedia stream → Kafka topic `wikiedits` |
| `consumer_db.py` | Part 3: topics → Postgres tables (consumer group `db-writer`) |
| `burst_detector.py` | Part 4: burst alerts → topic `edit-bursts` (consumer group `burst-detector`) |
| `dashboard.py` | Part 5: Streamlit dashboard |
| `docker-compose.yml` | Kafka, topic setup, Kafka UI, Postgres |
| `sql/schema.sql` | Table definitions |
| `calibration.py` | Phase 0 tool: samples the stream and tests burst thresholds |
| `.env.example` | Settings template (copy to `.env`) |
| `requirements.txt` | Python packages |

**Possible extensions:** a bot-activity-spike alert, page-protection log events as an extra burst signal, and Flink for windowed aggregations.
