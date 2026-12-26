# CRAN Downloads

Daily download counts for CRAN packages since 2012-10-01, sourced from the [cranlogs API](https://cranlogs.r-pkg.org/), which counts the logs of Posit's (formerly RStudio's) CRAN mirror. Data is published as a set of SQLite shard files attached to a single rolling GitHub release tag (`current`).

> [!IMPORTANT]
> **What these numbers mean, and what they do not.**
>
> - **One mirror.** CRAN has many mirrors, and only Posit's is counted.
> - **A day without a row is a day without downloads**, or a day cranlogs has not reported. Zeros are not stored.
> - **Only packages on CRAN are fetched.** Once a package is archived it gets no new rows. It stays in `downloads_summary` until it has had no row for 365 days.
> - **The summary windows count back from the day of the run.** The newest day or two are often not in yet, so `total_30d` can hold a day or two less than 30 days, while `avg_daily_30d` always divides by 30 and `trend` compares with 30 full days.
> - **Not comparable to the other download repositories** of R Observatory, which count other channels in other ways.

## Data Access

All shards live as assets on the [`current` release](https://github.com/r-observatory/cran-downloads/releases/tag/current). Each daily run uploads only the shards that changed; the rest remain unchanged.

The files are plain SQLite databases, not compressed. R stops a download after 60 seconds by default, so raise the limit first, as below.

### Recent data (last 400 days)

For most use cases, this is the only file you need. It contains the rolling 400-day window of `downloads_daily` plus the full `downloads_summary` table. It is about 740 MB; for totals and ranks alone, take the [summary](#summary-only) (2 MB).

```bash
gh release download current \
  --repo r-observatory/cran-downloads \
  --pattern "downloads-recent.db"
```

```r
options(timeout = 3600)
url <- "https://github.com/r-observatory/cran-downloads/releases/download/current/downloads-recent.db"
download.file(url, "downloads-recent.db", mode = "wb")

library(RSQLite)
con <- dbConnect(SQLite(), "downloads-recent.db")

# Last 30 days of ggplot2 downloads
dbGetQuery(con, "
  SELECT date, count FROM downloads_daily
  WHERE package = 'ggplot2'
  ORDER BY date DESC LIMIT 30
")

# Top packages by 30-day downloads
dbGetQuery(con, "
  SELECT package, total_30d, avg_daily_30d, rank_30d
  FROM downloads_summary
  ORDER BY rank_30d LIMIT 20
")

dbDisconnect(con)
```

```python
import sqlite3
import urllib.request

url = "https://github.com/r-observatory/cran-downloads/releases/download/current/downloads-recent.db"
urllib.request.urlretrieve(url, "downloads-recent.db")

con = sqlite3.connect("downloads-recent.db")
for row in con.execute("""
    SELECT package, total_30d, rank_30d
    FROM downloads_summary
    ORDER BY rank_30d LIMIT 10"""):
    print(row)
con.close()
```

### Per-year archives

Each calendar year has its own shard:

```bash
gh release download current \
  --repo r-observatory/cran-downloads \
  --pattern "downloads-2024.db"
```

### Full history (all years)

About 5 GB in all:

```bash
gh release download current \
  --repo r-observatory/cran-downloads \
  --pattern "downloads-20*.db"
```

SQLite attaches at most 10 databases at once by default, so read the years one after another:

```r
library(RSQLite)
shards <- sort(Sys.glob("downloads-20*.db"))
history <- do.call(rbind, lapply(shards, function(shard) {
  con <- dbConnect(SQLite(), shard)
  on.exit(dbDisconnect(con))
  dbGetQuery(con, "
    SELECT date, count FROM downloads_daily
    WHERE package = 'ggplot2'
    ORDER BY date
  ")
}))
```

### Summary only

For top-package lists, ranks, and trends with the smallest download:

```bash
gh release download current \
  --repo r-observatory/cran-downloads \
  --pattern "downloads-summary.db"
```

```sql
SELECT package, total_30d, rank_30d, trend
  FROM downloads_summary
 ORDER BY rank_30d LIMIT 50;
```

### Manifest

`manifest.json` lists which shards changed in the most recent run, which downstream consumers use for incremental updates. `summary.data_through` is the newest day the data holds, as `YYYY-MM-DD`, and `generated_at` is the time of the run.

```bash
gh release download current --pattern manifest.json --repo r-observatory/cran-downloads
cat manifest.json
```

## Example Queries

### Daily downloads for a package

```sql
SELECT date, count
  FROM downloads_daily
 WHERE package = 'dplyr'
 ORDER BY date DESC LIMIT 30;
```

### Top packages by monthly downloads

```sql
SELECT package, total_30d, avg_daily_30d, rank_30d, trend
  FROM downloads_summary
 ORDER BY rank_30d LIMIT 50;
```

### Fastest growing packages

```sql
SELECT package, total_30d, trend
  FROM downloads_summary
 WHERE total_30d > 1000
 ORDER BY trend DESC LIMIT 20;
```

## Updates

The pipeline runs daily at 07:00 UTC. The newest day is usually one or two days back; `summary.data_through` in the [manifest](#manifest) says which it is. A day that came in incomplete is fetched again later, and then its year shard is replaced too.

The dated releases (`v2026...`) are from before the rolling release and end on 2026-04-07. Use `current`.

## Schema

### `downloads_daily`

Daily download counts per package. Present in `downloads-recent.db` (last 400 days only) and in each `downloads-YYYY.db` archive (one year per file).

| Column | Type | Description |
|---|---|---|
| `package` | TEXT | Package name (PK part 1) |
| `date` | TEXT | Date in YYYY-MM-DD format (PK part 2) |
| `count` | INTEGER | Number of downloads that day |

### `downloads_summary`

One row per package with a download in the last 365 days, rebuilt each run. Present in `downloads-recent.db` and `downloads-summary.db`.

| Column | Type | Description |
|---|---|---|
| `package` | TEXT | Package name (PK) |
| `total_30d` | INTEGER | Total downloads in last 30 days |
| `total_90d` | INTEGER | Total downloads in last 90 days |
| `total_365d` | INTEGER | Total downloads in last 365 days |
| `rank_30d` | INTEGER | Rank by 30-day downloads |
| `rank_90d` | INTEGER | Rank by 90-day downloads |
| `rank_365d` | INTEGER | Rank by 365-day downloads |
| `avg_daily_30d` | REAL | Average daily downloads over 30 days |
| `trend` | REAL | Percentage change: last 30 days vs prior 30 days; `NULL` when the prior window is empty |

### `backfill_state`

The pipeline's own state: how far back it has fetched. Present in `downloads-recent.db`.

| Column | Type | Description |
|---|---|---|
| `key` | TEXT | State key (PK) |
| `value` | TEXT | State value |

### `repair_ledger`

The pipeline's own state. Dates with fewer than 20,000 packages are refetched by a repair pass. Many are low-traffic days where cranlogs has no more rows to give, so each attempt is logged here and a date is refetched at most once a week unless its package count changes. Present in `downloads-recent.db`.

| Column | Type | Description |
|---|---|---|
| `date` | TEXT | Date that was refetched (PK) |
| `attempted_on` | TEXT | Day of the last refetch |
| `pkg_count` | INTEGER | Distinct packages stored for `date` after that refetch |

### `data_dictionary`

What each table and column means. In every file the run writes; a past year's shard gets it when it is next replaced.

## License

Download data is sourced from the [cranlogs API](https://cranlogs.r-pkg.org/), which provides logs from the RStudio CRAN mirror. This repository provides the pipeline infrastructure and daily snapshots. Please respect the cranlogs API terms of use and rate limits.

## Feedback

Found a bug, a wrong number, or a missing package? Report it at [r-observatory/feedback](https://github.com/r-observatory/feedback/issues/new/choose). All feedback about R Observatory, the site, the data, and the pipelines, is tracked in one place.

## For maintainers

### Which packages are fetched

The package list is CRAN's `PACKAGES` index read with only the duplicates filter, so packages that declare `OS_type: windows`, or that need a newer R than the runner, are fetched too.

### Fetching packages again

A manual run can fetch named packages again from a start date, for packages whose history is missing:

```bash
gh workflow run update.yml --repo r-observatory/cran-downloads \
  -f backfill_packages="hespdiv,RDesk" -f backfill_from=2021-01-01
```

The run fetches those packages from `backfill_from` to yesterday after the daily fetch, inside the 45-minute budget it shares with the repair pass, and republishes every year shard from `backfill_from` on. The repair pass leaves alone the years loaded only for the request. `manifest.json` records the request under `summary.backfill_request`, with the rows it wrote and whether the budget ran out first. A request the budget cuts off keeps the rows fetched so far but is not resumed: the same dispatch starts again from `backfill_from`.

### When a file is missing from the release

`scripts/publish.R` puts each file on the release under the temporary name `incoming-<file>.part`, and deletes the old one only when the new one is whole. A run that stops before it has renamed the new file fails, and its summary gives the command that puts the file in place. Until that is done, no run changes the release.

Every run starts from `downloads-recent.db`, and stops when the release does not have it. If there is no `incoming-downloads-recent.db.part` either, build it again from the year shards of the last 400 days (until early February there are three):

```bash
gh release download current --repo r-observatory/cran-downloads \
  --pattern downloads-2025.db --pattern downloads-2026.db
cp downloads-2026.db downloads-recent.db
sqlite3 downloads-recent.db "ATTACH 'downloads-2025.db' AS y;
  INSERT INTO downloads_daily SELECT * FROM y.downloads_daily WHERE date >= date('now', '-400 days');"
gh release upload current downloads-recent.db --repo r-observatory/cran-downloads
```
