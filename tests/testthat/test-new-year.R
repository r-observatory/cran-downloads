# A run that stops between two files of the release, on the days when the files change over from one
# year to the next. update.R looks at the last day of the recent file to know which days and which
# year files a run needs, so the order in which the files go up decides whether a day can be lost.

skip_publish_tests()

.pkgs <- "boot,cli,hespdiv,laterR"  # what fixtures/cran-repo lists
.days <- function(from, to) format(seq(as.Date(from), as.Date(to), by = 1))
.held <- function(days) data.frame(package = "cli", date = days, count = seq_along(days) + 90L)

# The days a file holds.
.days_in <- function(path) {
  con <- DBI::dbConnect(RSQLite::SQLite(), path)
  on.exit(DBI::dbDisconnect(con))
  DBI::dbGetQuery(con, "SELECT DISTINCT date FROM downloads_daily ORDER BY date")$date
}

# A checkout after `Rscript scripts/update.R out/` on the day `today`: offline, against the fake gh.
.updated_on <- function(today, env = parent.frame()) {
  root <- local_checkout(env = env)
  script <- file.path(root, "scripts", "update.R")
  writeLines(c("unlockBinding('Sys.Date', baseenv())",
               sprintf("assign('Sys.Date', function() as.Date('%s'), baseenv())", today),
               readLines(script)), script)
  file.copy(file.path("..", "..", "dictionary.csv"), root)
  logs <- file.path(root, "downloads", "daily")
  dir.create(logs, recursive = TRUE)
  days <- .days("2026-12-29", "2027-01-04")
  for (from in days) for (to in days[days >= from]) {
    dir.create(file.path(logs, paste0(from, ":", to)))
    span <- .held(.days(from, to))
    writeLines(as.character(jsonlite::toJSON(
      list(list(package = "cli", downloads = data.frame(day = span$date, downloads = span$count))),
      auto_unbox = TRUE)), file.path(logs, paste0(from, ":", to), .pkgs))
  }
  withr::local_envvar(TZ = "UTC", CRANLOGS_URL = paste0("file://", root),
                      CRAN_REPO_URL = paste0("file://", normalizePath(file.path("fixtures", "cran-repo"))),
                      PACKAGE_COVERAGE_THRESHOLD = "1", BACKFILL_PACKAGES = "", BACKFILL_FROM = "")
  withr::local_dir(root)
  log <- suppressWarnings(system2(file.path(R.home("bin"), "Rscript"), c("--vanilla", "scripts/update.R", "out/"),
                                  stdout = TRUE, stderr = TRUE))
  expect_null(attr(log, "status"), info = paste(utils::tail(log, 5L), collapse = "\n"))
  root
}

# The release is whole up to the day `held`. The run of `first` stops at one of its files, and the run
# of the day after goes through. Tried at every file but the first, before which nothing is up.
expect_no_day_lost <- function(held, first) {
  dir <- withr::local_tempdir()
  days <- .days("2026-12-29", held)
  before <- list("manifest.json" = "{}", "downloads-summary.db" = "old summary")
  for (year in unique(substr(days, 1, 4))) {
    name <- sprintf("downloads-%s.db", year)
    before[[name]] <- file.path(dir, name)
    export_shard(before[[name]], .held(days[startsWith(days, year)]))
  }
  before[["downloads-recent.db"]] <- file.path(dir, "downloads-recent.db")
  export_shard(before[["downloads-recent.db"]], .held(days))

  step <- "Publish changed shards to \"current\" release"
  gh <- local_fake_gh(before)
  root <- .updated_on(first)
  files <- jsonlite::read_json(file.path(root, "out", "manifest.json"), simplifyVector = TRUE)$changed_shards
  for (file in setdiff(files[-1], "downloads-summary.db")) {
    info <- paste("the run of", first, "stopped at", file)
    gh <- local_fake_gh(before, fail = paste0("upload-", file))
    expect_gt(run_step(step, root)$status, 0L)
    gh$fail(character(0))
    expect_identical(run_step(step, .updated_on(format(as.Date(first) + 1L)))$status, 0L)

    now <- .days("2026-12-29", first)
    expect_identical(.days_in(gh$path("downloads-2026.db")), now[startsWith(now, "2026")], info = info)
    expect_identical(.days_in(gh$path("downloads-2027.db")), now[startsWith(now, "2027")], info = info)
    expect_identical(.days_in(gh$path("downloads-recent.db")), now, info = info)
  }
}

test_that("a run that stops between the year files and the recent file loses no day around New Year", {
  expect_no_day_lost(held = "2026-12-30", first = "2027-01-01")  # fetches 31 December
  expect_no_day_lost(held = "2026-12-31", first = "2027-01-02")  # fetches 1 January, a new file
  expect_no_day_lost(held = "2026-12-30", first = "2027-01-02")  # fetches both
})
