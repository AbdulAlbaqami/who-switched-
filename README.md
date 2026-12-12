# Who Switched? Congestion pricing and New York's taxi vs. Uber/Lyft market

All 1,293,714,947 NYC taxi and Uber/Lyft trips from January 2022 to August 2026, processed with Spark on Google Cloud Dataproc, analyzed in DuckDB, served from MongoDB Atlas, and queried in plain English by Claude over the MongoDB MCP server.

**The answer in brief**
- After the toll, the toll zone's market did move toward taxis. Against other trips, the taxi share of toll-zone trips rose **3.09 points** (26.26% → 29.89%, against 6.64% → 7.17%).
- That gain was **app-booked taxi trips** (Flex Fare trips, mostly sent by Uber), not riders hailing taxis on the street. Without them, the difference shrinks to **+0.17 points**, and toll-zone yellow trips *fell* 2.69% in 2025.
- Uber lost toll-zone trips (**−8.88%**, 2025 vs. 2024) while Lyft gained (**+8.70%**). The gap between the two groups was already widening before the toll (placebo: +1.50 points).
- Uber and Lyft riders paid **82.7%** of the toll on these trips (Jan 5, 2025 – Aug 31, 2026).

---

## 1. The problem

On January 5, 2025, New York began tolling every taxi and Uber/Lyft trip that starts, ends or passes through Manhattan below 60th Street: **$1.50 per Uber/Lyft trip and $0.75 per taxi trip**. The MTA reported that in the toll's first nine months, Uber/Lyft trips in the zone fell 4.5% and taxi trips rose 17% (average daily trips, Jan–Sep 2025 vs. 2024, as cited in the TLC's [February 2026 For-Hire Vehicle License Review](https://www.nyc.gov/assets/tlc/downloads/pdf/license-pause-report-2026-02.pdf)). But part of the taxi gain is Uber and Lyft passing ride requests to taxis, and the market was already shifting. Those figures don't separate what the toll caused from what would have happened anyway.

**Who has this problem.** The TLC and the MTA, judging whether the toll works and is fair. Uber, Lyft and taxi operators, deciding where to put drivers.

**What a good answer changes.** Whether the per-trip rates are set right, how to count trips the apps hand to taxis when judging the toll, and where service is gained or lost.

**Questions.**
1. **Core:** how much of the shift from Uber/Lyft to taxis in the toll zone did the toll itself cause?
2. **Second:** which neighborhoods' trips into the zone changed most, and who ended up paying the toll?

## 2. Findings

### Q1: the shift to taxis is real, but it is app-booked taxi trips

The design is a **difference-in-differences** on taxi share. Toll-zone trips (those that start or end in one of 38 inside zones) are compared with all other trips, before the toll (Jan 1, 2022 – Jan 4, 2025) and after it (Jan 5, 2025 – Aug 31, 2026). All counts are valid trips (section 6). The notebooks write every table and chart named below to `outputs/` (not committed); the charts are shown in [`notebooks/02_analysis.ipynb`](notebooks/02_analysis.ipynb). Full table: `did_sensitivity.csv`.

| Definition | Change in taxi share, toll zone | Change, other trips | **DiD (points)** |
|---|---|---|---|
| **Main: valid trips, full window** | 26.26% → 29.89% | 6.64% → 7.17% | **+3.09** |
| All trips, no quality rules | | | +3.55 |
| Border zones left out | | | +2.83 |
| Same dates a year apart (Jan 5 – Dec 31, 2025 vs. 2024) | | | +2.40 |
| **Placebo:** a pretend toll on Jan 5, 2024 (2024 vs. 2023) | | | **+1.50** |
| **Flex Fare (app-booked) taxi trips left out** | 25.22% → 24.55% | 6.31% → 5.47% | **+0.17** |
| Placebo, Flex Fare trips left out | | | +0.43 |


- **Parallel trends.** Before the toll, the gap between the groups drifted up about 0.41 points a year (19.58 points in 2022, 18.84 in 2023, 20.32 in 2024). It then jumped to 22.72 in 2025 and stayed there (22.58 in 2026). The placebo is not zero (+1.50), so the full-window +3.09 overstates what the toll did by itself (`gap_by_year.csv`, `pretrend.csv`).
- **The taxi gain is Flex Fare trips.** These are yellow trips booked through an app at an upfront price (`payment_type` 0 in the TLC's data dictionary). They were about 3% of valid yellow trips in 2022–2023, about 10% in 2024, and 22–26% in 2025–2026 (`flex_fare_by_year.csv`). Leave them out and the DiD falls to +0.17, and toll-zone yellow trips fell 2.69% in 2025 instead of rising 13.24%.
- **Per service, 2025 vs. 2024** (calendar years, toll-zone trips, `atlas_answers.csv`): Uber 59,328,295 → 54,059,639 (**−8.88%**), Lyft 20,028,940 → 21,772,009 (**+8.70%**), yellow 29,073,054 → 32,922,288 (**+13.24%**).


**Why did forwarding grow?** Three kinds of evidence, kept apart:

- **Measured (this project).**
  - The Flex Fare share was 2–3% through most of 2023 and 9–13% from March to December 2024. After the toll it was 14–15% in January 2025, 21–23% in February and 26–32% by June 2025 (`flex_fare_monthly.csv`).
  - It grew as much on yellow trips outside the zone (25.7% in 2025) as inside it (22.5%), and most of those trips pay no toll. So the fee gap can't be the only reason.
  - From June to August 2026, the only months whose files record who sent the request, every yellow trip with a request source is a Flex Fare trip. Uber sent 79% of the toll-zone Flex Fare trips, Lyft 7%, and the taxi apps' own customers 14%. Uber forwards about the same share of yellow trips inside the zone (20.9%) as outside it (20.1%) (`request_source_2026.csv`).
- **Stated by the TLC** (February 2026 report, pages 2–3).
  - Uber forwards requests "through partnerships with e-hail apps Curb and Arro". This lets it "encourage their drivers to remain in the outer boroughs without changing passengers' ability to get rides in Manhattan."
  - More than 80% of forwarded trips start in Manhattan, and over 800,000 Uber requests in Manhattan were forwarded in January 2026.
  - The fees "may have contributed", but forwarding "may be a larger factor."
- **Assumed, not tested.**
  - Uber can't add cars: new FHV licenses are capped, and the fleet is 14% smaller than in 2019 (TLC report).
  - Minimum driver pay and app "lockouts" (TLC report) may make spare taxis a cheaper way to cover Manhattan's busy hours. This link is my assumption.
  - The fee gap ($1.50 vs. $0.75) fits the step-up in January–February 2025.
  - The rules made forwarding easy. Uber put NYC taxis in its app in 2022 through Curb and Arro at UberX prices ([Fortune](https://fortune.com/2022/03/24/uber-curb-new-york-city-taxi-deal-app/)), and the TLC's Flex Fare pilot (upfront app prices for taxis, since 2018) became permanent on September 21, 2024 ([TLC](https://www.nyc.gov/assets/tlc/downloads/pdf/flex_fare_rule_package_08_14_24.pdf)).
  - I found no published event that explains the March 2024 jump.

**Limit:** before June 2026, the data says a taxi trip was app-booked, not which app booked it.

### Q2: where trips changed, and who paid

**Neighborhoods** (trips *into* the toll zone by pickup zone, Jan 5 – Dec 31, 2025 vs. 2024, `neighborhoods_top_bottom.csv`). Upper Manhattan, just north of the zone, lost the most Uber/Lyft trips into it. Taxi trips from the same zones rose sharply, so total trips barely moved:

| Pickup zone | Uber/Lyft into the zone | Yellow into the zone | All trips |
|---|---|---|---|
| Bloomingdale | −19.52% | +53.24% | −2.12% |
| Morningside Heights | −16.50% | +76.31% | −1.48% |
| Central Harlem | −16.43% | +123.16% | −1.98% |
| Manhattan Valley | −16.02% | +30.21% | −2.40% |
| East Harlem North | −15.93% | +158.06% | −1.72% |


**Who paid** (`who_paid.csv`, `atlas_answers.csv`). Uber/Lyft riders pay twice the taxi rate per trip. In calendar 2025 the toll on these trips came to $142,228,477.50: Uber riders $83,769,100.50, Lyft riders $33,361,555.50, taxi riders $25,097,821.50. Uber + Lyft paid **82.35%** in 2025, and **82.7%** over Jan 5, 2025 – Aug 31, 2026. Trips that pass through the zone without stopping also pay, but they count as "other trips". The toll column sizes them: of trips that neither start nor end inside (pass-through and border-zone trips), 2.27% of Uber's, 2.51% of Lyft's and 9.80% of yellow's paid the toll.


**Second source: transit** (`mta_join_periods.csv`). Joined on date, the MTA's daily subway ridership was 15.4% higher per day after the toll than before, and bus ridership 2.0% higher. Over the same periods, toll-zone Uber/Lyft trips per day fell 5.09% and toll-zone yellow trips rose 13.60%. This is systemwide ridership, so it can't say who switched where. It shows the toll-zone change happened while transit grew.

### Ask it twice: one number, three engines, one published figure

Uber + Lyft trips that start or end in the toll zone, 2025 vs. 2024 (`ask_it_twice_3ways.csv`):

| Computed by | 2024 | 2025 | Change |
|---|---|---|---|
| Spark SQL over 1.29B silver trips ([`spark/sql/15_ask_it_twice.sql`](spark/sql/15_ask_it_twice.sql)) | 79,357,235 | 75,831,648 | −4.44% |
| MQL in Atlas over zone_month ([`atlas/mql/ask_it_twice.json`](atlas/mql/ask_it_twice.json)) | 79,357,235 | 75,831,648 | −4.44% |
| DuckDB over gold ([`analysis/sql/13_ask_it_twice.sql`](analysis/sql/13_ask_it_twice.sql)) | 79,357,235 | 75,831,648 | −4.44% |
| **Published** (MTA via the TLC report, average daily trips, Jan–Sep) | | | **−4.5%** (taxis +17%) |
| **Ours on the published basis** (all trips per day, Jan–Sep) | 225,998 | 215,810 | **−4.51%** (taxis **+17.17%**) |

The three engines agree exactly. On the published basis we reproduce the MTA's figures to the decimal. So our zone definition matches theirs, and our headline differs only because of the window and the quality rules (`ask_it_twice_variants.csv`).

## 3. Data sources

| Source | Size / rate | How it was obtained | Right to use |
|---|---|---|---|
| **NYC TLC High Volume FHV trip records** (Uber, Lyft), Jan 2022 – Aug 2026 | 56 monthly Parquet files, 27.1 GB, 1,096,152,946 trips; a new month every month, about 2 months late | [`ingest/copy_to_gcs.sh`](ingest/copy_to_gcs.sh) streams each file from the TLC's server (`d37ci6vzurychx.cloudfront.net/trip-data`) into Cloud Storage | Public data published by NYC for anyone to use ([TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)) |
| **NYC TLC yellow taxi trip records**, same window | 56 files, 3.3 GB, 197,562,001 trips | same script | same |
| **TLC taxi zone lookup** | 265 zones | downloaded once ([`ref/taxi_zone_lookup.csv`](ref/taxi_zone_lookup.csv)) | same |
| **MTA Daily Ridership and Traffic: Beginning 2020** (data.ny.gov `sayj-mze2`) | 18,723 rows (one per day per mode), daily | [`ingest/fetch_mta_ridership.sh`](ingest/fetch_mta_ridership.sh): one API request, checked against the portal's row count, copied into bronze | Public data published by the MTA on New York State's open data portal |
| **TLC February 2026 For-Hire Vehicle License Review** | 8-page report | read for the published −4.5% / +17% and the forwarding figures | Public report, cited |

**Big data.** 1,293,714,947 trips, 30.4 GB of compressed Parquet. One month of Uber/Lyft trips is about 3.7 GB as plain text, so the full window is roughly 200 GB unpacked, many times a laptop's memory. The silver layer alone is 24.4 GB compressed. Exact trip counts come from every file's footer ([`ref/monthly_trip_counts.csv`](ref/monthly_trip_counts.csv)).

**What made it hard, and how each challenge was handled**

| Challenge | What I did | Evidence |
|---|---|---|
| The TLC's server blocks heavy request rates (HTTP 403 after a burst of downloads) | One file at a time, retries with waits, a size check per file; streamed straight into the bucket from a small VM in us-east1 (Cloud Shell's upload is capped at about 1.5 MB/s) | 112 files, 30,361,112,743 bytes, 24 minutes |
| Schema drift across 4.7 years: zone IDs INTEGER in some files and BIGINT in others; `airport_fee` renamed `Airport_fee` in Feb 2023; the toll column only from Jan 2025; `request_source` only from Jun 2026 | Spark reads each file with its own schema and casts it to one shared schema in SQL ([`spark/sql/01_*`](spark/sql/)) | `outputs/schema_drift.csv`; trips in = footer counts for all 112 files |
| No routes, only pickup and dropoff zones, and no toll-zone flag | The toll zone is derived from the data: the 38 pickup zones where at least 90% of Uber/Lyft pickups paid the toll (Jan 5 – Mar 31, 2025). A toll-zone trip starts or ends inside, in every year. Pass-through trips are sized with the toll column | [`ref/toll_zone_list.csv`](ref/toll_zone_list.csv), `toll_share_by_zone.png` (in `notebooks/01_eda.ipynb`) |
| Six zones straddle 60th Street (54–69% paid) | Kept as "border" (outside in the main analysis), dropped in a sensitivity check | DiD +2.83 without them |
| The TLC doesn't vouch for the records' accuracy | Five quality rules flagged per trip, **nothing dropped**; every analysis uses valid trips | `outputs/quality_by_year.csv` |
| Uber and Lyft pass ride requests to taxis, which blurs the switch being measured | Found in EDA: yellow records with `payment_type` 0 and negative fares, which the old fare rule marked invalid, are "Flex Fare trips" in the TLC's data dictionary. Fixed the rule at the source, rebuilt all 112 files, and report the DiD with and without them | Rebuild log: all checks passed; DiD +3.09 vs. +0.17 |

## 4. Architecture

```mermaid
flowchart LR
  TLC["NYC TLC trip files<br/>112 monthly Parquet files<br/>30.4 GB, 1.29B trips"] -->|"ingest/copy_to_gcs.sh<br/>VM in us-east1"| RAW
  MTA["MTA daily ridership<br/>data.ny.gov sayj-mze2"] -->|"ingest/fetch_mta_ridership.sh"| RAW
  subgraph GCS["Google Cloud Storage, us-east1"]
    RAW["Bronze: raw/<br/>files as published"]
    SIL["Silver: silver/trips/<br/>1.29B trips, one schema,<br/>quality flags"]
    GOLD["Gold: gold/<br/>od_day, zone_day, zone_month"]
  end
  RAW -->|"Spark SQL on Dataproc<br/>1 master + 2 workers"| SIL
  SIL -->|"Spark SQL"| GOLD
  GOLD -->|"zone_day, 4.3M rows"| DUCK["DuckDB on the laptop<br/>notebooks/02_analysis.ipynb"]
  RAW -->|"MTA file"| DUCK
  DUCK --> OUT["outputs/<br/>tables and charts"]
  GOLD -->|"atlas/load_zone_month.py"| ATLAS["MongoDB Atlas M0<br/>zone_month, zones"]
  ATLAS -->|"MongoDB MCP server<br/>read-only"| CLAUDE["Claude Desktop<br/>questions in plain English"]
  ATLAS -.->|"MQL"| CHECK["atlas/check_answers.py<br/>Spark SQL = MQL = DuckDB"]
  GOLD -.->|"Spark SQL, DuckDB"| CHECK
```

| Stage | Tool | Its job | Why it fits |
|---|---|---|---|
| Ingest | Bash + `gcloud` on a temporary VM | Copy 112 files from the TLC into the bucket | A VM in the bucket's region uploads at about 30 MB/s; one file at a time respects the TLC's rate limit |
| Store | **Google Cloud Storage**, Parquet | Bronze, silver and gold layers | Billions of rows written once and read by column in full scans; partitions by service and month let a query skip what it doesn't need |
| Transform | **Spark on Dataproc** | Read 112 files with drifting schemas, cast, flag, aggregate 1.29B trips into gold | **Scale out:** the data is many times one machine's memory. Spark splits the files across 12 vCPUs and rebuilds everything in about 28 minutes, and the cluster is deleted after each run |
| Analyze | **DuckDB** | EDA, parallel trends, DiD, neighborhoods, who paid, the MTA join | After Spark, zone_day is 4.3M rows (54 MB), about 300 times fewer than the trips; an in-process columnar engine scans it in under a second, reading straight from the bucket |
| Serve | **MongoDB Atlas** | One document per pickup zone × month (14,616), every service nested inside; the MQL half of ask it twice | Questions come one zone-month or a few months at a time; one document answers one; indexed on (zone_id, month) and month; 9.2 MB on the free tier |
| AI step | **Claude with the MongoDB MCP server** | Answers plain-English questions by writing MQL against Atlas; every demo answer checked against DuckDB and Spark | Read-only twice over: the server's `--readOnly` flag and a read-only database user |

**Layers and data model:** bronze (files as published), silver (one row per trip in one schema, quality flags, nothing dropped), gold (od_day, the fact table; zone_day; zone_month), with zones and days as dimensions of a star schema. Gold tables: od_day (day × service × pickup zone × dropoff zone, 111,411,831 rows), zone_day (day × service × pickup zone × dropoff group, 4,330,206 rows), zone_month (pickup zone × month, 14,616 rows, each service nested).

**Refresh.** Claude queries Atlas live. The data refreshes monthly, about two months late. A new month is one run of the ingest script for that month, then `spark/submit.sh run` for that month (it adds the month to silver and rebuilds gold), then `atlas/load_zone_month.py` (it swaps the new collections in with no downtime).

**Not built, and why.** *Streaming:* the TLC publishes monthly files about two months late, so there is no live feed to stream. *Atlas Search:* the data has no free text to search. *An orchestrator (Airflow):* the refresh is three commands, and Airflow would mean paid Cloud Composer or a local install. *A dashboard or app:* the static charts and the live MCP demo cover the findings.

## 5. EDA (what the data looks like, and what it changed)

Notebooks: [`notebooks/01_eda.ipynb`](notebooks/01_eda.ipynb) (Phase 1: exact counts from all 112 file footers, schema drift, the toll-zone derivation, first results on a 12-file sample) and [`notebooks/02_analysis.ipynb`](notebooks/02_analysis.ipynb) (full window, plus the Spark profile over all silver trips).

- **Shape:** 1,293,714,947 trips. Uber/Lyft carry 85% of them. Monthly trips per service over the whole window: `monthly_trips_full.png`.
- **Missing values and outliers:** 3.8–6.2% of trips fail at least one rule in each service-year (`quality_by_year.csv`; per column: `missing_full.csv`). For Uber/Lyft it is almost all unknown zones (about 4%). For yellow it is mostly distances of zero or over 100 miles (1.5–3.2%), then fares and durations.
- **Distributions** over all silver trips (`profile_full.csv`, `histograms_full.csv`, `distributions_2025.png`). Yellow fares spike at $70, the JFK flat fare.
- **Surprises that shaped the design:**
  1. **The toll zone isn't flagged in the data.** The toll column showed which zones always pay, so the zone list is derived from it.
  2. **Negative yellow fares jumped in 2025.** Split by payment type over all raw yellow files, most negative-fare records with payment types 2, 3, 4 and 6 (cash, no charge, dispute, void) have a positive "twin" (88–89% each year): they are reversals and stay invalid. The payment-type-0 records are Flex Fare trips, real trips, so the rule was fixed and the whole pipeline rebuilt (`negative_fares_by_type.csv`).
  3. **The 2024 trend.** The gap was already widening before the toll, so the placebo became part of the main result.


## 6. Queries and checks

Every query is its own file: 17 Spark SQL files in [`spark/sql/`](spark/sql/), 15 DuckDB files in [`analysis/sql/`](analysis/sql/), and 4 MQL pipelines in [`atlas/mql/`](atlas/mql/) with their DuckDB twins in [`atlas/sql/`](atlas/sql/). The main ones:

| Query | Engine | What makes it non-trivial | Result |
|---|---|---|---|
| [`01_silver_*.sql`](spark/sql/) + [`02_silver_rules.sql`](spark/sql/02_silver_rules.sql) | Spark | 112 files with drifting schemas cast to one; five rule flags per trip over 1.29B rows | silver/trips |
| [`05_gold_zone_day.sql`](spark/sql/05_gold_zone_day.sql), [`06_gold_zone_month.sql`](spark/sql/06_gold_zone_month.sql) | Spark | The zones dimension joined twice (pickup and dropoff); a window over a month number (`RANGE BETWEEN 12 PRECEDING AND 12 PRECEDING`) for last year's value; services nested with `map_from_entries` | gold |
| [`14_yellow_twins.sql`](spark/sql/14_yellow_twins.sql) | Spark | A self-join over every raw yellow record, looking for each negative fare's positive twin | `negative_fares_by_type.csv` |
| [`07_did.sql`](analysis/sql/07_did.sql) | DuckDB | The 2×2 DiD table with `FILTER` aggregates, run once per definition (main, all trips, border out, same dates, placebo, Flex Fare out) | `did_sensitivity.csv` |
| [`06_pretrend.sql`](analysis/sql/06_pretrend.sql) | DuckDB | Monthly gap between the groups, fitted with `regr_slope` over the 36 pre-toll months | `pretrend.csv` |
| [`08_neighborhoods.sql`](analysis/sql/08_neighborhoods.sql) | DuckDB | `GROUPING SETS` (zone and area levels in one pass) and `RANK()` over the change | `neighborhoods.csv` |
| [`10_mta_join.sql`](analysis/sql/10_mta_join.sql) | DuckDB | A join across sources on date (the days dimension holds the MTA figures); a window index against the same month of 2024 | `mta_join_periods.csv` |
| [`ask_it_twice.json`](atlas/mql/ask_it_twice.json) | MQL | 9 stages: `$objectToArray` + `$unwind` to turn nested services into rows, a second `$unwind` for the "Uber + Lyft" label, `$group` with `$cond` | `ask_it_twice_3ways.csv` |

**Results checked against the source** (each script exits with an error if a check fails):
- **Trips in = the TLC's own counts:** silver rows per file = footer counts, for all 112 files ([`03_check_trips_in.sql`](spark/sql/03_check_trips_in.sql)).
- **Every layer holds the same trips:** silver = od_day = zone_day = zone_month, per service and month, 168 of 168 ([`07_check_layers.sql`](spark/sql/07_check_layers.sql)).
- **Two engines, two code paths:** Spark's od_day = the Phase 1 notebook's DuckDB od_day for January 2025, row for row ([`spark/check_against_notebook.py`](spark/check_against_notebook.py)).
- **Atlas = gold:** documents, valid, toll and fee-paid trips per month and service, fees to the cent (`outputs/atlas_load_check.csv`).
- **Ask it twice:** Spark = MQL = DuckDB, and the published figures reproduced on their own basis (above).
- **Phase 1's first result reproduced** from the full run (Phase 1 used a 6-month sample: [`ref/did_2x2.csv`](ref/did_2x2.csv), [`ref/trip_changes.csv`](ref/trip_changes.csv)); the analysis notebook ends with 38 of 38 checks passed.
- **The MCP demo's answers** are checked against the DuckDB and Spark numbers.

**Performance**

| What | Time | Why |
|---|---|---|
| Ingest, 112 files (30.4 GB) | 24 min on an e2-standard-2 VM | Streams into the bucket in the same region; Cloud Shell would have taken about 5.5 hours |
| Full Spark rebuild, all 112 files | about 28 min (silver 1,046 s, od_day 390 s, zone_day 34 s, zone_month 17 s) | 12 vCPUs read the 112 files in parallel; a later run for one month rewrites only that month's silver partition, then rebuilds gold |
| Spark ask it twice over silver | 49 s, vs. about 15 min for the full-data profile | Partition pruning (only the 2024–2025 folders) and column pruning (3 columns of Parquet) |
| MQL ask it twice in Atlas | about 115 ms | The `month` index: 6,264 of 14,616 documents examined |
| DuckDB load of gold from the bucket | about 4 s; each analysis query under 1 s | zone_day is 54 MB |

## 7. Demo: Claude over the MongoDB MCP server

Claude Desktop starts `mongodb-mcp-server` and connects as a **read-only** Atlas user. The server also runs with `--readOnly`, its write, connect and Atlas admin tools are disabled, and telemetry is off ([`mcp/claude_desktop_config.example.json`](mcp/claude_desktop_config.example.json), placeholders only). Claude gets the project's definitions and rules as instructions ([`mcp/demo_instructions.txt`](mcp/demo_instructions.txt)), writes the MQL itself and answers in plain English. In a test run of five questions, all five answers matched the checked numbers; the fifth was a question the data can't answer, and Claude declined it. [`mcp/smoke_test.py`](mcp/smoke_test.py) starts the server the same way without Claude, checks that no write tool is offered, and runs the ask-it-twice pipeline through it.

## 8. How to run

**Prerequisites.** A Google Cloud project with billing (a free trial is enough) and `gcloud` logged in; Python 3 (built and tested with 3.14); Node.js (for `npx`, which starts the MCP server); a MongoDB Atlas M0 (free) cluster with a database user `readWrite` on `who_switched` and a read-only one, and your IP on its network access list; Claude Desktop for the demo.

```bash
git clone <this repo> && cd <repo>
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env        # fill in GCP_PROJECT, GCP_REGION, GCS_BUCKET, MONGODB_URI, MONGODB_URI_READONLY
```

| Stage | Command (from the repo folder) | Time, cost |
|---|---|---|
| 0. Bucket and reference files | `gcloud services enable storage.googleapis.com compute.googleapis.com dataproc.googleapis.com`<br>`gcloud storage buckets create gs://BUCKET --location=us-east1 --uniform-bucket-level-access --public-access-prevention`<br>`gcloud storage cp ref/taxi_zone_lookup.csv ref/toll_zone_list.csv ref/monthly_trip_counts.csv gs://BUCKET/ref/` | a minute; storage about $1.14/month for all layers |
| 1. Ingest the TLC files (bronze) | On a temporary VM in us-east1, exactly as in the header of [`ingest/copy_to_gcs.sh`](ingest/copy_to_gcs.sh): `./copy_to_gcs.sh BUCKET` (all 112 files) or `./copy_to_gcs.sh BUCKET 2025-01 2025-01` (one month); then delete the VM | 24 min; cents |
| 1b. Ingest the MTA file (bronze) | `ingest/fetch_mta_ridership.sh` | seconds; free |
| 2. Spark: silver and gold | `spark/submit.sh create` → `spark/submit.sh test` (unit tests on the cluster) → `spark/submit.sh run 2022-01 2026-08 gs://BUCKET` → `spark/submit.sh checks gs://BUCKET` (EDA profile, payment-type check, ask it twice) → `spark/submit.sh delete` | about 28 min + the checks job; about $0.75/hour of cluster |
| 3. Analysis in DuckDB | `.venv/bin/python tools/build_02_analysis.py` (writes the notebook's cells) then `.venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/02_analysis.ipynb` | about 1 min; reads about 55 MB from the bucket |
| 4. Load Atlas and ask it twice | `.venv/bin/python atlas/load_zone_month.py` then `.venv/bin/python atlas/check_answers.py` | under a minute; free tier |
| 5. MCP demo | `.venv/bin/python mcp/smoke_test.py`; then copy [`mcp/claude_desktop_config.example.json`](mcp/claude_desktop_config.example.json) into Claude Desktop's config (Settings → Developer → Edit Config) with the read-only connection string, restart Claude Desktop, create a project with [`mcp/demo_instructions.txt`](mcp/demo_instructions.txt) as its instructions, and ask, for example, "How did Uber + Lyft trips in the toll zone change in 2025 vs. 2024?" | free |

The analysis and Atlas scripts read gold straight from the bucket with `gcloud`'s short-lived login token (valid one hour, never stored), so they need `gcloud` logged in and no extra key. Phase 1's notebook (`notebooks/01_eda.ipynb`) downloads its own 12 sample files (3.25 GB) into `data/raw/`. Data is never committed; `data/` and `outputs/` are git-ignored. Local tests that need no cloud: `.venv/bin/python spark/tests/test_local.py`.

## 9. Repository

```
├── README.md                 this file
├── ingest/                   TLC files → Cloud Storage (copy_to_gcs.sh); MTA ridership (fetch_mta_ridership.sh)
├── spark/                    build_tables.py (bronze → silver → gold, with checks), run_checks.py (EDA profile,
│   ├── sql/                  payment-type check, ask it twice), submit.sh (Dataproc), one Spark SQL query per file,
│   └── tests/                unit tests (run on the cluster) and local tests; check_against_notebook.py
├── analysis/sql/             one DuckDB query per file, run by notebooks/02_analysis.ipynb
├── notebooks/                01_eda.ipynb (Phase 1), 02_analysis.ipynb (full-window analysis, 38 checks)
├── tools/build_02_analysis.py  writes every cell of 02_analysis.ipynb
├── atlas/                    load_zone_month.py, check_answers.py, mql/ (pipelines), sql/ (DuckDB twins)
├── mcp/                      Claude Desktop config example (placeholders), the demo's instructions, smoke test
├── ref/                      the TLC's zone lookup; Phase 1 results the pipeline reads (toll-zone list, footer counts, first DiD)
├── outputs/                  tables and charts written by the notebooks (git-ignored)
├── requirements.txt, .env.example, .gitignore
```

## 10. Limits

- **Not a causal estimate on its own.** The placebo shows the groups were already drifting apart in 2024, and the toll arrived while Flex Fare forwarding was growing. The DiD bounds the toll's effect rather than pinning it down.
- The TLC records only pickup and dropoff zones, so trips that pass through the zone count as "other trips" (2–10% of them paid the toll).
- Who booked a taxi trip is recorded only from June 2026.
- Fare fields of Flex Fare trips aren't the metered fare (they can be negative), so no finding uses fare averages.
- The MTA's ridership is systemwide, not toll-zone riders.

## 11. AI use

Claude (Anthropic) was used in this project.
