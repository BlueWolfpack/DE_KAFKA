# WikiEdits: Live Wikipedia Edit Pipeline

**Live dashboard:** !!![add Streamlit URL here once deployed]!!!

> Status: Phase 0 (design) complete; Phase 1 (infrastructure) in progress. Sections 2–5 record the data source and the design decisions made before building, using a 20-minute calibration sample of the live stream (`calibration.py`).

---

## 1. Story

For this project, I am going to be interested in bursts of edits. A sudden cluster of edits to one article from several people often signals breaking news or an edit war. This pipeline detects those bursts as they happen across five language Wikipedias.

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
| Volume is high (measured: 39.7 events/sec across all wikis) | Filter in the producer (see Decision 1); after filtering, 2.68 events/sec remain |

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
| `meta.id` | string (UUID) | Unique id of the event across the whole stream | **Candidate unique id** |
| `meta.dt` | string (ISO 8601, UTC) | When the event was produced | **Candidate timestamp** |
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
- **Two clocks.** `meta.dt` is the event time. The time your consumer writes the row is a different time. Storing both lets the dashboard show pipeline lag.

- **Dropped connections.** During the sample the stream dropped twice and the client resumed with `Last-Event-ID`, so reconnect handling is required in the producer.

---

## 4. Design decisions

### Decision 1: scope (what enters Kafka)

| Option | Pros | Cons |
|---|---|---|
| A. Everything | Simplest; most data | High volume; Wikidata bot edits dominate the charts |
| B. Only Wikipedias (`server_name` ends in `wikipedia.org`) | Matches the "Wikipedia" story; still busy | Drops Wikidata/Commons |
| C. A short list (e.g. English, Spanish, German, French, Chinese Wikipedia) | Clean category for charts; predictable volume | Must confirm the volume still keeps the stream busy |
| D. Only English Wikipedia | Smallest, easiest to explain | Weaker category field (only one wiki) |

Also decide: keep all `type`s, or only `edit` + `new`? Keep all namespaces, or only articles (`namespace == 0`)?

**Decision:** I will work on a suBset of Wikipedia articles. This subset will be based on language (English, Spanish, Chinese (zhwiki), German, and French). This will allow us to get reasonable data without too much noise or having the database fill up too fast (important because a free database has storage limitations). Keep only `edit` and `new` for articles (`namespace == 0`).

### Decision 2: event schema (what each Kafka message contains)

The assignment requires at least 6 fields, including a unique id, a timestamp, a category field and a numeric field. Candidate fields:

| Field in your event | From raw field | Required role |
|---|---|---|
| `event_id` | `meta.id` | unique id |
| `event_time` | `meta.dt` | timestamp |
| `wiki` | `wiki` | category |
| `change_type` | `type` | category |
| `byte_change` | `length.new − length.old` | numeric |
| `page_title` | `title` | |
| `is_bot` | `bot` | |
| `editor_hash` | hash of `user` ||
| `page_url` | `meta.uri` ||

**Decision:** 

We will not keep track of revision numbers, just the changes in the byte length.

I decided not to store `user` or `is_anonymous`, instead we will use a hash to determine number of entities changing a page.

Bots are still measured to see how many people are doing it by hand versus how many have set up a bot to do something as an increase in by-hand submissions could indicate something more important to people is happening.

`ingested_at` is a column what will be added by the database.

### Decision 3: unique id

| Option | Notes |
|---|---|
| `meta.id` (UUID) | Globally unique across all wikis; recommended |
| `wiki` + `id` (composite) | Also unique, but two columns |
| Generate your own UUID in the producer | Unique, but a resent event gets a *new* id, so duplicates can't be detected |

**Decision:** 

We will use `meta.id` from Wikipedia to ensure uniqueness as the event `meta.id` stays the same even if the event is resent (avoids duplication).

### Decision 4: timestamp

| Option | Notes |
|---|---|
| `meta.dt` (ISO string) | Readable, includes time zone (UTC) |
| `timestamp` (Unix seconds) | Easy arithmetic, second-level precision |
| Also add `ingested_at` in the consumer | Lets the dashboard show lag (event time vs. stored time) |

**Decision:** 

We will use `meta.dt` for the timestamp. The storage consumer will add `ingested_at`. This will allow us to see the time and the lag time.

### Decision 5: topic

- **Name:** should describe the domain, e.g. `wiki-edits` or `wikipedia.recent-changes`.
- **Partitions:** the class lab used 3. More partitions allow more consumers in one group to share the work.
- **Second topic for Part 4 (if used):** e.g. `wiki-alerts`.

**Decision:** main topic `wikiedits`, partitions `3`, derived topic `edit-bursts` - Alerts

Possible extension: bot activity spike

### Decision 6: message key (the README must justify this in one sentence)

Messages with the same key always go to the same partition, so their order is kept. The question is: **whose order matters for your processing?**

| Key | Order kept for… | Good for | Risk |
|---|---|---|---|
| `wiki` | All events of one wiki | Per-wiki totals and rates | Skew: one huge wiki floods one partition |
| `page_title` (or `wiki:title`) | All edits to one page | Edit wars, hot pages, per-page sequences | Spread is good; Main Page–style hot spots are rare |
| No key | Nothing | Even spread | Can't do per-entity ordering |

*Write your one-sentence justification. Link it to your derived metric from Decision 8.*

**Decision:** key = `wiki:page_title`, because every edit to a given article lands in the same partition in order, so the burst consumer sees that article's complete edit sequence, and that including the wiki keeps same-named articles in different languages separate.

### Decision 7: rate control

| Option | Notes |
|---|---|
| Send every event that passes the filter | Most realistic |
| Sample (e.g. keep 1 in N) | Lowers load on a free hosted database |
| Throttle (max events per second) | Predictable, but delays events |

Keep the free tier of your hosted database in mind: thousands of rows per minute add up fast. Also decide whether old rows get deleted after some time.

**Decision:** 

Send every event that passes the filter. If we filter too much then we miss edit spikes. We should plan to delete raw edits older than 2 days (may change later), and keep alerts permanently, since alerts are tiny.

Check: at the measured 2.68 events/sec, 2 days is about 460,000 rows, roughly 150 MB including indexes, which fits a free hosted database.

### Decision 8: the derived result (Part 4)

| Idea | How it works | Output |
|---|---|---|
| Edits per minute per wiki | Tumbling 1-minute window, count by `wiki` | Table `edits_per_minute` |
| Bot share | Rolling share of edits made by bots | Table or topic |
| Large-deletion alert | `byte_change` below a threshold (e.g. −5,000 bytes), especially by anonymous users | Topic `wiki-alerts` + table |
| **Edit-burst alert (hot page)** | **Same page edited N times within M minutes** | **Alert topic + table** |
| Rolling average edit size | Moving average of `abs(byte_change)` per wiki | Table |

**Decision:** 

5 or more edits by non-bots to the same article within a sliding 10-minute window, from at least 2 distinct editors, with a 10-minute cooldown per article.

Calibration (20-minute sample): this rule fired 5 alerts, about 1.3 per 5 minutes, which flags unusual activity without constant alerts. Without the 2-editor condition the same rule fired 19 times, mostly one person saving an article repeatedly (two of the five busiest articles had 8 edits from a single editor).

The 2-editor condition matters a lot. Without it, the alert goes out 19 times instead of 5 during the calibration run. The sample shows why: two of the busiest articles had 8 edits from a single editor. That's one person saving repeatedly, not a burst

#### Alert message format

```json
{
    "alert_id": "...", "wiki": "enwiki", "page_title": "Some Breaking Story", "edit_count": 6, "distinct_editors": 4, "window_minutes": 10, "first_edit_at": "2026-12-07T18:02:11Z", "detected_at": "2026-12-07T18:09:40Z"
}
```

### Decision 9: database

| Option | Notes |
|---|---|
| Postgres in Docker for local development + hosted Postgres (Supabase / Neon) for the deployed dashboard | Same SQL both places; switch with a `DATABASE_URL` environment variable |
| Hosted Postgres only | One fewer moving part; needs internet during development |

**Decision:** Postgres in Docker for local development and Supabase for the deployed dashboard, switched with `DATABASE_URL`.


## 5. Decision summary

| # | Decision | Choice |
|---|---|---|
| 1 | Scope | English, Spanish, Chinese, German and French Wikipedia; `edit` and `new` events on articles only (namespace 0) |
| 2 | Event fields | `event_id`, `event_time`, `wiki`, `change_type`, `page_title`, `byte_change`, `is_bot`, `editor_hash`, `page_url`; database adds `ingested_at` |
| 3 | Unique id | `meta.id` (UUID from Wikimedia), stored as `event_id` |
| 4 | Timestamp | `meta.dt` as `event_time`; storage consumer adds `ingested_at` to measure lag |
| 5 | Topic name / partitions | Main topic `wikiedits`, 3 partitions; derived topic `edit-bursts` |
| 6 | Message key + justification | `wiki:page_title`, so each article's edits arrive in order at the burst consumer, and same-named articles in different languages stay separate |
| 7 | Rate control | Send every event that passes the filter; delete raw edits older than 2 days, keep alerts permanently |
| 8 | Derived result | Edit-burst alert: 5+ non-bot edits to one article within a sliding 10-minute window, from 2+ distinct editors, 10-minute cooldown (about 1.3 alerts per 5 minutes in calibration) |
| 9 | Database | Postgres in Docker for local development; Supabase for the deployed dashboard, switched with `DATABASE_URL` |

---

## 6. Sections to complete in later phases

- System architecture diagram
- How to run (docker compose, producer, consumers, dashboard)
- Database schema
- Dashboard: summary numbers and charts
- Outcome and screenshots

## Notes for submission 

**burst_detector.py**
> Runs in its own consumer group, burst-detector, so it gets a full copy of every edit without taking anything from db-writer. That's the consumer-group idea from class, and worth one line in your README.