#!/usr/bin/env Rscript
# CRAN Downloads — shard-aware producer.
# Pulls only touched-year shards, runs update logic, exports changed shards.

options(timeout = 120)

library(RSQLite)
library(jsonlite)
library(DBI)

# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------
`%||%` <- function(a, b) if (is.null(a)) b else a

# ---------------------------------------------------------------------------
# Source helpers.R — resolve path whether invoked via Rscript or source()
# ---------------------------------------------------------------------------
helpers_dir <- tryCatch(
  dirname(sys.frame(1)$ofile),
  error = function(e) {
    args <- commandArgs(trailingOnly = FALSE)
    f    <- sub("--file=", "", grep("--file=", args, value = TRUE))
    if (length(f) == 1L && nzchar(f)) dirname(normalizePath(f)) else "scripts"
  }
)
source(file.path(helpers_dir, "helpers.R"))
source(file.path(helpers_dir, "dictionary.R"))

# ---------------------------------------------------------------------------
# CLI: output directory for changed shards + manifest
# ---------------------------------------------------------------------------
args <- commandArgs(trailingOnly = TRUE)
out_dir <- if (length(args) >= 1) args[1] else "out"
dir.create(out_dir, showWarnings = FALSE, recursive = TRUE)
cat("Output directory:", out_dir, "\n")

WORK_DB                    <- file.path(out_dir, "_working.db")
RECENT_WINDOW              <- 400L
BACKFILL_TARGET            <- as.Date("2012-10-01")
# The 2012-10-01 .. 2020 history was backfilled in one pass (full per-package,
# uncapped) and published directly to the "current" release, so the incremental
# crawl is no longer needed. Disabling it also stops it from re-pulling and
# re-publishing those complete year shards with the capped package set. Set back
# to TRUE to resume the crawl. Forward fetch and repair are unaffected.
BACKFILL_ENABLED           <- FALSE
BACKFILL_CHUNK_DAYS        <- 30L
REPAIR_BATCH               <- 30L
PACKAGE_COVERAGE_THRESHOLD <- as.integer(Sys.getenv("PACKAGE_COVERAGE_THRESHOLD", "20000"))
# Low-traffic days sit below the threshold for good (cranlogs returns the same
# rows every time), so a date is refetched at most once per REPAIR_RETRY_DAYS
# unless its package count changed.
REPAIR_RETRY_DAYS          <- 7L
# Wall-clock minutes backfill + repair may use, so the forward fetch always
# reaches the publish step inside the 120-minute job timeout.
MAINTENANCE_BUDGET_MIN     <- as.numeric(Sys.getenv("MAINTENANCE_BUDGET_MIN", "45"))
# A dispatch may name packages to fetch again from a start date. Parsed before
# anything is downloaded, so a bad request stops here.
BACKFILL_REQUEST           <- parse_backfill_request(Sys.getenv("BACKFILL_PACKAGES"),
                                                     Sys.getenv("BACKFILL_FROM"),
                                                     Sys.Date() - 1L)

# ---------------------------------------------------------------------------
# Helpers: ask gh about the rolling "current" release.
# ---------------------------------------------------------------------------
PUBLISH_REPO <- "r-observatory/cran-downloads"

gh <- function(args) {
  out <- suppressWarnings(system2("gh", args, stdout = TRUE, stderr = TRUE))
  list(status = as.integer(attr(out, "status") %||% 0L), output = as.character(out))
}

# Whether the release exists. Only the very first run finds none.
RELEASED <- gh_release_exists(gh, PUBLISH_REPO)

# Download one asset. Returns the exit status (0 = success), after three tries
# unless the release does not have the asset.
gh_download <- function(pattern, dir) {
  for (i in 1:3) {
    r <- gh(c("release", "download", "current", "--repo", PUBLISH_REPO,
              "--pattern", pattern, "--dir", dir, "--clobber"))
    if (r$status == 0L || any(grepl("no assets match", r$output, fixed = TRUE))) break
    if (i < 3) Sys.sleep(5 * i)
  }
  r$status
}

# Asset names on the release; stops when they cannot be listed.
gh_release_assets <- function() {
  if (!RELEASED) return(character(0))
  r <- gh(c("release", "view", "current", "--repo", PUBLISH_REPO,
            "--json", "assets", "--jq", shQuote(".assets[].name")))
  release_asset_names(r$output, r$status)
}

# ===========================================================================
# 1. Pull downloads-recent.db from the "current" release (always needed).
#    If the release doesn't exist yet (first run), proceed with empty state.
# ===========================================================================
cat("=== 1. Discover and pull shards ===\n")

recent_status <- if (RELEASED) gh_download("downloads-recent.db", out_dir) else 1L
recent_path   <- file.path(out_dir, "downloads-recent.db")
recent_present <- file.exists(recent_path)
check_recent_pulled(RELEASED, recent_present, recent_status, gh_release_assets)

if (!recent_present) {
  cat("  No prior 'current' release found — initializing from scratch\n")
} else {
  cat("  Loaded downloads-recent.db\n")
}

# Open working DB
unlink(WORK_DB)
con <- DBI::dbConnect(RSQLite::SQLite(), WORK_DB)
on.exit(try(DBI::dbDisconnect(con), silent = TRUE), add = TRUE)
on.exit(unlink(WORK_DB), add = TRUE)

invisible(DBI::dbExecute(con, "PRAGMA journal_mode=WAL"))
invisible(DBI::dbExecute(con, "PRAGMA synchronous=NORMAL"))

invisible(DBI::dbExecute(con, "
  CREATE TABLE IF NOT EXISTS downloads_daily (
    package TEXT NOT NULL,
    date    TEXT NOT NULL,
    count   INTEGER NOT NULL,
    PRIMARY KEY (package, date)
  )"))
invisible(DBI::dbExecute(con, "CREATE INDEX IF NOT EXISTS idx_dd_date ON downloads_daily(date)"))
invisible(DBI::dbExecute(con, "
  CREATE TABLE IF NOT EXISTS downloads_summary (
    package       TEXT PRIMARY KEY,
    total_30d     INTEGER,
    total_90d     INTEGER,
    total_365d    INTEGER,
    rank_30d      INTEGER,
    rank_90d      INTEGER,
    rank_365d     INTEGER,
    avg_daily_30d REAL,
    trend         REAL
  )"))
invisible(DBI::dbExecute(con, "
  CREATE TABLE IF NOT EXISTS backfill_state (
    key   TEXT PRIMARY KEY,
    value TEXT
  )"))
invisible(DBI::dbExecute(con, REPAIR_LEDGER_SQL))
prior_ledger <- read_repair_ledger(con)

if (recent_present) {
  invisible(DBI::dbExecute(con, sprintf("ATTACH DATABASE '%s' AS recent",
                              normalizePath(recent_path, mustWork = TRUE))))
  invisible(DBI::dbExecute(con,
    "INSERT OR REPLACE INTO downloads_daily SELECT * FROM recent.downloads_daily"))
  has_bf <- nrow(DBI::dbGetQuery(con,
    "SELECT name FROM recent.sqlite_master WHERE name = 'backfill_state'")) > 0
  if (has_bf) {
    invisible(DBI::dbExecute(con,
      "INSERT OR REPLACE INTO backfill_state SELECT * FROM recent.backfill_state"))
  }
  prior_ledger <- read_repair_ledger(con, schema = "recent")
  invisible(DBI::dbExecute(con, "DETACH DATABASE recent"))
  if (nrow(prior_ledger) > 0) {
    invisible(DBI::dbExecute(con,
      "INSERT OR REPLACE INTO repair_ledger (date, attempted_on, pkg_count) VALUES (?, ?, ?)",
      params = list(prior_ledger$date, prior_ledger$attempted_on,
                    as.integer(prior_ledger$pkg_count))))
  }
  cat("  Seeded working DB from downloads-recent.db (repair ledger:",
      nrow(prior_ledger), "dates)\n")
}

# ===========================================================================
# 2. Determine which years this run will touch.
#    We derive forward_dates, backfill_range, and repair_dates from the
#    current working DB state — same logic as in the old update.R — and feed
#    them into compute_touched_years() to decide which year shards to pull.
# ===========================================================================
cat("=== 2. Compute touched years ===\n")

today     <- Sys.Date()
yesterday <- today - 1L

latest_date <- {
  r <- DBI::dbGetQuery(con, "SELECT MAX(date) AS d FROM downloads_daily")
  if (is.na(r$d[1])) NULL else as.Date(r$d[1])
}

forward_start <- if (is.null(latest_date)) today - 30L else latest_date + 1L
forward_dates <- if (forward_start <= yesterday) {
  seq(forward_start, yesterday, by = 1)
} else {
  as.Date(character(0))
}

frontier_row <- DBI::dbGetQuery(con,
  "SELECT value FROM backfill_state WHERE key = 'backfill_frontier'")
frontier <- if (nrow(frontier_row) > 0) as.Date(frontier_row$value[1]) else (today - 30L)

backfill_range <- if (BACKFILL_ENABLED && frontier > BACKFILL_TARGET) {
  chunk_end   <- frontier - 1L
  chunk_start <- max(frontier - BACKFILL_CHUNK_DAYS, BACKFILL_TARGET)
  list(start = chunk_start, end = chunk_end)
} else {
  NULL
}

partial_dates_sql <- sprintf("
  SELECT date, COUNT(DISTINCT package) AS pkg_count
    FROM downloads_daily
   GROUP BY date
  HAVING pkg_count < %d", PACKAGE_COVERAGE_THRESHOLD)

# Only the recent window is loaded here, so dates older than it are known
# through the ledger (with the count recorded at their last attempt).
partial_recent <- DBI::dbGetQuery(con, partial_dates_sql)
ledger_only    <- prior_ledger[!(prior_ledger$date %in% partial_recent$date) &
                                 prior_ledger$pkg_count < PACKAGE_COVERAGE_THRESHOLD,
                               c("date", "pkg_count"), drop = FALSE]
repair_dates <- select_repair_dates(
  rbind(partial_recent, ledger_only), prior_ledger, today = today,
  retry_days = REPAIR_RETRY_DAYS, limit = REPAIR_BATCH)

# The repair pass keeps to the years this run touches for its own reasons.
repair_years  <- compute_touched_years(forward_dates, backfill_range, repair_dates)
touched_years <- compute_touched_years(forward_dates, backfill_range, repair_dates,
                                       BACKFILL_REQUEST)
cat("  Forward dates:   ", length(forward_dates), "days\n")
cat("  Backfill range:  ",
    if (is.null(backfill_range)) "none" else paste(backfill_range$start, "to", backfill_range$end),
    "\n")
cat("  Repair dates:    ", length(repair_dates), "due of",
    nrow(partial_recent) + nrow(ledger_only), "known partial\n")
cat("  Requested:       ",
    if (is.null(BACKFILL_REQUEST)) "none" else
      sprintf("%d packages from %s", length(BACKFILL_REQUEST$packages), BACKFILL_REQUEST$start),
    "\n")
cat("  Touched years:   ", paste(touched_years, collapse = ", "), "\n")

# ===========================================================================
# 3. Pull each touched-year shard into the working DB.
# ===========================================================================
cat("=== 3. Pull year shards ===\n")

# Days and rows of each year shard as pulled, for the check before publishing.
published_stats <- list()

for (yr in touched_years) {
  shard      <- sprintf("downloads-%04d.db", yr)
  shard_path <- file.path(out_dir, shard)
  status     <- 0L
  if (!file.exists(shard_path)) {
    status <- gh_download(shard, out_dir)
  }
  # A past year missing here would be republished short, so the run stops.
  check_shard_pulled(yr, file.exists(shard_path), as.integer(format(today, "%Y")), status)
  if (file.exists(shard_path)) {
    published_stats[[shard]] <- shard_stats(shard_path)
    invisible(DBI::dbExecute(con, sprintf("ATTACH DATABASE '%s' AS yr",
                                normalizePath(shard_path, mustWork = TRUE))))
    invisible(DBI::dbExecute(con,
      "INSERT OR REPLACE INTO downloads_daily SELECT * FROM yr.downloads_daily"))
    invisible(DBI::dbExecute(con, "DETACH DATABASE yr"))
    cat("  Loaded shard:", shard, "\n")
  } else {
    cat("  Shard not in release (new year):", shard, "\n")
  }
}

# ===========================================================================
# 4. Forward / Backfill / Repair  (verbatim from prior update.R)
# ===========================================================================

# ---------------------------------------------------------------------------
# Fetch CRAN package list once (reused by forward fetch and backfill)
# ---------------------------------------------------------------------------
cran_packages <- tryCatch({
  cran_package_names(Sys.getenv("CRAN_REPO_URL", "https://cloud.r-project.org"))
}, error = function(e) {
  cat("Warning: Could not get available.packages:", e$message, "\n")
  character(0)
})
cat("Found", length(cran_packages), "packages on CRAN\n")

# ---------------------------------------------------------------------------
# Tracking variables for release notes
# ---------------------------------------------------------------------------
rows_added    <- 0L
forward_rows  <- 0L
backfill_rows <- 0L
repair_rows   <- 0L
request_rows  <- 0L
request_truncated <- FALSE

# fetch_downloads() lives in helpers.R.

# ---------------------------------------------------------------------------
# Helper: insert download data into DB in a transaction
# ---------------------------------------------------------------------------
insert_downloads <- function(con, df) {
  if (is.null(df) || nrow(df) == 0) return(0L)

  dbBegin(con)
  tryCatch({
    # Use parameterized batch insert
    dbExecute(con,
      "INSERT OR REPLACE INTO downloads_daily (package, date, count) VALUES (?, ?, ?)",
      params = list(df$package, df$date, df$count)
    )
    dbCommit(con)
    nrow(df)
  }, error = function(e) {
    cat("  Insert error:", e$message, "\n")
    tryCatch(dbRollback(con), error = function(e2) NULL)
    0L
  })
}

# =========================================================================
# Forward Fetch (new days since last in DB)
# =========================================================================
cat("\n=== 4a. Forward Fetch ===\n")
tryCatch({
  today <- Sys.Date()
  yesterday <- today - 1  # cranlogs data delayed ~1 day

  # Find latest date in DB
  latest_row <- dbGetQuery(con, "SELECT MAX(date) AS max_date FROM downloads_daily")
  latest_date <- latest_row$max_date[1]

  if (is.na(latest_date) || is.null(latest_date)) {
    # No data yet: start from 30 days ago
    start_date <- today - 30
    cat("  No existing data. Starting from", format(start_date), "\n")
  } else {
    start_date <- as.Date(latest_date) + 1
    cat("  Latest date in DB:", latest_date, "\n")
    cat("  Fetching from", format(start_date), "to", format(yesterday), "\n")
  }

  if (start_date <= yesterday) {
    pkgs <- cran_packages

    if (length(pkgs) > 0) {
      cat("  Using", length(pkgs), "packages from CRAN\n")
      cat("  Fetching downloads from", format(start_date), "to", format(yesterday), "\n")

      result_df <- fetch_downloads(pkgs, start_date, yesterday)
      if (nrow(result_df) > 0) {
        n <- insert_downloads(con, result_df)
        forward_rows <- n
        rows_added <- rows_added + n
        cat("  Inserted", n, "forward-fetch rows\n")
      } else {
        cat("  No download data returned from API\n")
      }
    } else {
      cat("  No packages found, skipping forward fetch\n")
    }
  } else {
    cat("  Already up to date\n")
  }
}, error = function(e) {
  cat("  ERROR:", e$message, "\n")
})

# =========================================================================
# Backfill (extend history backwards by 1 month each run)
# =========================================================================
maint_deadline <- Sys.time() + MAINTENANCE_BUDGET_MIN * 60
cat("\nBackfill + repair budget:", MAINTENANCE_BUDGET_MIN, "min (until",
    format(maint_deadline, "%H:%M:%S", tz = "UTC"), "UTC)\n")

# =========================================================================
# Requested backfill: the dispatch's packages from its start date, after the
# forward fetch and inside the maintenance budget
# =========================================================================
if (!is.null(BACKFILL_REQUEST)) {
  cat("\n=== 4a2. Requested backfill ===\n")
  tryCatch({
    cat("  Fetching", length(BACKFILL_REQUEST$packages), "packages from",
        format(BACKFILL_REQUEST$start), "to", format(BACKFILL_REQUEST$end), "\n")
    result_df <- fetch_downloads(BACKFILL_REQUEST$packages, BACKFILL_REQUEST$start,
                                 BACKFILL_REQUEST$end, deadline = maint_deadline)
    request_rows      <- insert_downloads(con, result_df)
    request_truncated <- isTRUE(attr(result_df, "truncated"))
    rows_added <- rows_added + request_rows
    cat("  Inserted", request_rows, "rows\n")
    if (request_truncated) cat("  Budget reached before the end; the rest was not fetched\n")
  }, error = function(e) {
    cat("  ERROR:", e$message, "\n")
  })
}

cat("\n=== 4b. Backfill ===\n")
if (!BACKFILL_ENABLED) cat("  Backfill disabled (BACKFILL_ENABLED = FALSE)\n")
if (BACKFILL_ENABLED) tryCatch({
  today <- Sys.Date()
  backfill_target <- BACKFILL_TARGET

  # Read current backfill frontier
  frontier_row <- dbGetQuery(con,
    "SELECT value FROM backfill_state WHERE key = 'backfill_frontier'")

  if (nrow(frontier_row) == 0) {
    # First run: set frontier to (today - 30)
    frontier <- today - 30
    dbExecute(con,
      "INSERT OR REPLACE INTO backfill_state (key, value) VALUES ('backfill_frontier', ?)",
      params = list(format(frontier, "%Y-%m-%d")))
    cat("  Initialized backfill frontier to", format(frontier), "\n")
  } else {
    frontier <- as.Date(frontier_row$value[1])
    cat("  Current backfill frontier:", format(frontier), "\n")
  }

  if (frontier > backfill_target) {
    # Fetch one month backwards
    backfill_end <- frontier - 1
    backfill_start <- frontier - 30
    if (backfill_start < backfill_target) backfill_start <- backfill_target

    cat("  Backfilling from", format(backfill_start), "to", format(backfill_end), "\n")

    pkgs <- cran_packages

    if (length(pkgs) > 0) {
      cat("  Fetching backfill downloads for", length(pkgs), "packages\n")
      result_df <- fetch_downloads(pkgs, backfill_start, backfill_end,
                                   deadline = maint_deadline)
      if (nrow(result_df) > 0) {
        n <- insert_downloads(con, result_df)
        backfill_rows <- n
        rows_added <- rows_added + n
        cat("  Inserted", n, "backfill rows\n")
      } else {
        cat("  No backfill data returned from API\n")
      }

      if (isTRUE(attr(result_df, "truncated"))) {
        cat("  Budget reached mid-chunk; frontier stays at", format(frontier), "\n")
      } else {
        dbExecute(con,
          "INSERT OR REPLACE INTO backfill_state (key, value) VALUES ('backfill_frontier', ?)",
          params = list(format(backfill_start, "%Y-%m-%d")))
        cat("  Updated backfill frontier to", format(backfill_start), "\n")
      }
    } else {
      cat("  No packages found, skipping backfill\n")
    }
  } else {
    cat("  Backfill complete (reached", format(backfill_target), ")\n")
  }
}, error = function(e) {
  cat("  ERROR:", e$message, "\n")
})

# =========================================================================
# Repair partial-coverage dates
# =========================================================================
# Refetch dates below PACKAGE_COVERAGE_THRESHOLD packages, skipping any date
# refetched in the last REPAIR_RETRY_DAYS whose count has not changed since,
# and stopping when the backfill + repair budget runs out.
cat("\n=== 4c. Repair Partial Coverage ===\n")
repair_attempted <- character(0)
tryCatch({
  partial <- dbGetQuery(con, partial_dates_sql)
  # Only dates in a shard this run exports can be repaired for good, and a year
  # loaded only for a requested backfill is not repaired.
  partial <- repair_candidates(partial, repair_years)
  ledger  <- read_repair_ledger(con)
  due     <- select_repair_dates(partial, ledger, today = Sys.Date(),
                                 retry_days = REPAIR_RETRY_DAYS,
                                 limit = REPAIR_BATCH)

  cat("  Found", nrow(partial), "partial-coverage dates;", length(due),
      "due for a refetch\n")

  pkgs <- cran_packages
  if (length(due) > 0 && length(pkgs) > 0) {
    chunks <- group_contiguous_dates(due)
    cat("  Grouped into", length(chunks), "contiguous chunk(s)\n")
    for (ch in chunks) {
      if (seconds_left(maint_deadline) <= 0) {
        cat("  Budget spent; deferring the remaining chunks to the next run\n")
        break
      }
      span <- as.integer(ch$end - ch$start) + 1L
      cat("  Fetching", length(pkgs), "packages for",
          format(ch$start), "to", format(ch$end), "(", span, "days)\n")

      result_df <- fetch_downloads(pkgs, ch$start, ch$end, deadline = maint_deadline)
      if (nrow(result_df) > 0) {
        n <- insert_downloads(con, result_df)
        repair_rows <- repair_rows + n
        rows_added <- rows_added + n
        cat("    Inserted/updated", n, "rows\n")
      }
      if (isTRUE(attr(result_df, "truncated"))) {
        cat("    Budget reached mid-chunk; not recorded as attempted\n")
        break
      }
      chunk_dates <- format(seq(ch$start, ch$end, by = 1), "%Y-%m-%d")
      record_repair_attempts(con, chunk_dates, attempted_on = Sys.Date())
      repair_attempted <- c(repair_attempted, chunk_dates)
    }
  }
}, error = function(e) {
  cat("  Repair ERROR:", e$message, "\n")
})

# =========================================================================
# 5. Rebuild downloads_summary
# =========================================================================
cat("\n=== 5. Rebuild Summary ===\n")
tryCatch({
  today <- Sys.Date()

  # Check if we have any data
  row_count <- dbGetQuery(con, "SELECT COUNT(*) AS n FROM downloads_daily")$n
  if (row_count == 0) {
    cat("  No download data yet, skipping summary\n")
  } else {
    cat("  Building summary from", row_count, "daily rows\n")

    dbBegin(con)
    dbExecute(con, "DELETE FROM downloads_summary")
    dbExecute(con, sprintf("
      INSERT INTO downloads_summary (package, total_30d, total_90d, total_365d,
                                     avg_daily_30d, trend)
      SELECT
        package,
        SUM(CASE WHEN date >= date('%s', '-30 days') THEN count ELSE 0 END) AS total_30d,
        SUM(CASE WHEN date >= date('%s', '-90 days') THEN count ELSE 0 END) AS total_90d,
        SUM(CASE WHEN date >= date('%s', '-365 days') THEN count ELSE 0 END) AS total_365d,
        ROUND(SUM(CASE WHEN date >= date('%s', '-30 days') THEN count ELSE 0 END) / 30.0, 2) AS avg_daily_30d,
        CASE
          WHEN SUM(CASE WHEN date >= date('%s', '-60 days') AND date < date('%s', '-30 days')
                        THEN count ELSE 0 END) > 0
          THEN ROUND(
            (SUM(CASE WHEN date >= date('%s', '-30 days') THEN count ELSE 0 END) * 1.0 /
             SUM(CASE WHEN date >= date('%s', '-60 days') AND date < date('%s', '-30 days')
                      THEN count ELSE 0 END) - 1.0) * 100.0, 2)
          ELSE NULL
        END AS trend
      FROM downloads_daily
      WHERE date >= date('%s', '-365 days')
      GROUP BY package
    ", format(today), format(today), format(today), format(today),
       format(today), format(today), format(today), format(today),
       format(today), format(today)))

    # Compute ranks using window functions (avoids O(n^2) correlated subqueries)
    dbExecute(con, "
      CREATE TEMP TABLE ranked AS
      SELECT package,
        RANK() OVER (ORDER BY total_30d DESC) as r30,
        RANK() OVER (ORDER BY total_90d DESC) as r90,
        RANK() OVER (ORDER BY total_365d DESC) as r365
      FROM downloads_summary
    ")
    dbExecute(con, "
      UPDATE downloads_summary SET
        rank_30d = (SELECT r30 FROM ranked WHERE ranked.package = downloads_summary.package),
        rank_90d = (SELECT r90 FROM ranked WHERE ranked.package = downloads_summary.package),
        rank_365d = (SELECT r365 FROM ranked WHERE ranked.package = downloads_summary.package)
    ")
    dbExecute(con, "DROP TABLE ranked")
    dbCommit(con)

    summary_count <- dbGetQuery(con, "SELECT COUNT(*) AS n FROM downloads_summary")$n
    cat("  Summary rebuilt with", summary_count, "packages\n")
  }
}, error = function(e) {
  cat("  ERROR:", e$message, "\n")
  tryCatch(dbRollback(con), error = function(e2) NULL)
})

# ===========================================================================
# 6. Determine changed years (for now: identical to touched_years).
# ===========================================================================
changed_years <- touched_years

# ===========================================================================
# 7. Export shards: recent, summary, and each changed-year shard.
# ===========================================================================
cat("\n=== 7. Export shards ===\n")

# Export recent shard
recent_rows <- extract_recent_rows(con, today = today, window_days = RECENT_WINDOW)
recent_out  <- file.path(out_dir, "downloads-recent.db")
export_shard(recent_out, recent_rows)
cat("  Exported downloads-recent.db (", nrow(recent_rows), "rows )\n")

# Persist backfill_state into downloads-recent.db so the next run can read it
{
  rc <- DBI::dbConnect(RSQLite::SQLite(), recent_out)
  DBI::dbExecute(rc,
    "CREATE TABLE IF NOT EXISTS backfill_state (key TEXT PRIMARY KEY, value TEXT)")
  # Copy from working DB
  work_bf <- DBI::dbGetQuery(con,
    "SELECT key, value FROM backfill_state")
  if (nrow(work_bf) > 0) {
    DBI::dbExecute(rc,
      "INSERT OR REPLACE INTO backfill_state (key, value) VALUES (?, ?)",
      params = list(work_bf$key, work_bf$value))
  }
  DBI::dbExecute(rc, REPAIR_LEDGER_SQL)
  work_ledger <- read_repair_ledger(con)
  if (nrow(work_ledger) > 0) {
    DBI::dbExecute(rc,
      "INSERT OR REPLACE INTO repair_ledger (date, attempted_on, pkg_count) VALUES (?, ?, ?)",
      params = list(work_ledger$date, work_ledger$attempted_on,
                    as.integer(work_ledger$pkg_count)))
  }
  DBI::dbDisconnect(rc)
}

# Export summary shard
summary_out <- file.path(out_dir, "downloads-summary.db")
summary_df  <- DBI::dbGetQuery(con, "SELECT * FROM downloads_summary")
export_summary_shard(summary_out, summary_df)
cat("  Exported downloads-summary.db (", nrow(summary_df), "rows )\n")

# Export each changed year shard. One that holds fewer days or rows than the
# published shard stops the run here, before the publish step. A shard that was
# not there to pull is compared with the release as it is now.
for (yr in changed_years) {
  rows       <- extract_year_rows(con, yr)
  shard_name <- sprintf("downloads-%04d.db", yr)
  shard_out  <- file.path(out_dir, shard_name)
  export_shard(shard_out, rows)
  cat("  Exported", shard_name, "(", nrow(rows), "rows )\n")
  published <- published_stats[[shard_name]] %||%
    published_shard_stats(shard_name, gh_release_assets, gh_download,
                          file.path(out_dir, "_published"))
  check_shard_not_shrunk(shard_name, shard_stats(shard_out), published)
}

# The order in which the files go up. The next run takes the last day of the
# recent file for the last day there is. So that file goes up after the year
# files, and those go up oldest first: a run that stops in between is then made
# up for by the next one. The other way round, a run that stops on 1 January
# would leave 31 December out of the old year's file for good.
changed_shards <- c(
  sprintf("downloads-%04d.db", sort(changed_years)),
  "downloads-recent.db",
  "downloads-summary.db"
)

# What each table and column means, from dictionary.csv, in every file written
# above. The year shards this run leaves alone are not rewritten for it.
cat("\n=== 7b. Data dictionary ===\n")
describe_files(file.path(out_dir, changed_shards),
               file.path(helpers_dir, "..", "dictionary.csv"))

# ===========================================================================
# 8. Write manifest.json
# ===========================================================================
cat("\n=== 8. Write manifest ===\n")

tag <- sprintf("v%s", format(Sys.time(), "%Y%m%d-%H%M%S", tz = "UTC"))

# The working DB only contains rows from touched years + the rolling recent
# window — not every shard on the release. So "working_db_rows" is what we
# can honestly report from this process. Computing the union across every
# year shard would require downloading shards we deliberately skipped.
working_db_rows <- DBI::dbGetQuery(con,
  "SELECT COUNT(*) AS n FROM downloads_daily")$n

# Integrity / completeness core for the summary DB the downstream merge pulls.
# Computed from the finalized on-disk downloads-summary.db (written above) so
# db_bytes/db_sha256 describe the exact bytes uploaded to the release.
#
# complete = TRUE: the DB holds the full, non-partial dataset (a full rebuild
# each run, not an incremental/partial one); freshness is tracked separately
# via generated_at and the fingerprint. A pipeline with a genuine
# partial/bootstrap state would derive this flag instead of hardcoding it.
integrity_core <- summary_integrity_core(summary_out, complete = TRUE)

write_manifest(
  path           = file.path(out_dir, "manifest.json"),
  changed_shards = changed_shards,
  tag            = tag,
  core           = integrity_core,
  summary        = list(
    forward_rows     = forward_rows  %||% 0L,
    backfill_rows    = backfill_rows %||% 0L,
    repair_rows      = repair_rows   %||% 0L,
    repair_dates_attempted = length(repair_attempted),
    data_through     = latest_daily_date(con),
    backfill_request = if (is.null(BACKFILL_REQUEST)) NULL else list(
      packages  = as.list(BACKFILL_REQUEST$packages),
      from      = format(BACKFILL_REQUEST$start),
      rows      = request_rows,
      truncated = request_truncated),
    working_db_rows  = working_db_rows,
    note             = paste("working_db_rows counts rows from touched years +",
                             "recent window only; sum each year shard for the",
                             "true total across all release assets"),
    date_range_in_working_db = list(
      min = DBI::dbGetQuery(con, "SELECT MIN(date) AS d FROM downloads_daily")$d,
      max = DBI::dbGetQuery(con, "SELECT MAX(date) AS d FROM downloads_daily")$d
    )
  )
)
cat("  Wrote manifest.json\n")

# ===========================================================================
# 9. Write release_notes.md (used by the workflow's release publishing step)
# ===========================================================================
writeLines(
  sprintf("## CRAN Downloads %s\n\nSee manifest.json for changed shards.\n", tag),
  file.path(out_dir, "release_notes.md")
)
cat("  Wrote release_notes.md\n")

# Disconnect working DB (on.exit also covers this, but be explicit)
try(DBI::dbDisconnect(con), silent = TRUE)

cat("\nDone. Changed shards:\n  - ", paste(changed_shards, collapse = "\n  - "), "\n")
