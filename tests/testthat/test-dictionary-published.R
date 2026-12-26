# dictionary.csv against the files that scripts/update.R writes.
if (!exists("read_dictionary", mode = "function")) {
  source(normalizePath(file.path("..", "..", "scripts", "dictionary.R")))
}
.repo_root <- normalizePath(file.path("..", ".."))

# Stands in for gh: the release is the folder $STUB_RELEASE. Any call the run
# should not make exits 3.
.gh_stub <- r"---[#!/bin/sh
case "$1 $2 $3 $6" in
  "api -i repos/"*) echo "HTTP/2.0 200 OK" ;;
  "release download current --pattern")
    [ -f "$STUB_RELEASE/$7" ] || { echo "no assets match" >&2; exit 1; }
    cp "$STUB_RELEASE/$7" "$9" ;;
  "release view current --json") ls "$STUB_RELEASE" ;;
  *) echo "unexpected gh call: $*" >&2; exit 3 ;;
esac
]---"

# Runs update.R offline: the release holds the day before yesterday, and
# cranlogs answers for yesterday.
.run_update <- function(out, script = file.path(.repo_root, "scripts", "update.R"),
                        env = parent.frame()) {
  dir <- withr::local_tempdir(.local_envir = env)
  bin <- file.path(dir, "bin")
  release <- file.path(dir, "release")
  dir.create(bin)
  dir.create(release)
  writeLines(.gh_stub, file.path(bin, "gh"))
  Sys.chmod(file.path(bin, "gh"), "755")

  yesterday <- as.Date(format(Sys.time(), tz = "UTC")) - 1L
  held <- data.frame(package = c("boot", "cli"), date = format(yesterday - 1L), count = c(4L, 90L))
  export_shard(file.path(release, "downloads-recent.db"), held)
  year <- format(yesterday, "%Y")
  export_shard(file.path(release, sprintf("downloads-%s.db", year)),
               held[substr(held$date, 1, 4) == year, ])

  answer <- file.path(dir, "downloads", "daily", paste0(yesterday, ":", yesterday))
  dir.create(answer, recursive = TRUE)
  writeLines(sprintf('[{"package":"cli","downloads":[{"day":"%s","downloads":95}]}]', yesterday),
             file.path(answer, "boot,cli,hespdiv,laterR"))

  withr::local_envvar(
    PATH = paste(bin, Sys.getenv("PATH"), sep = .Platform$path.sep), TZ = "UTC",
    STUB_RELEASE = release, CRANLOGS_URL = paste0("file://", dir),
    CRAN_REPO_URL = paste0("file://", file.path(.repo_root, "tests", "testthat", "fixtures", "cran-repo")),
    PACKAGE_COVERAGE_THRESHOLD = "1", BACKFILL_PACKAGES = "", BACKFILL_FROM = "")
  log <- suppressWarnings(system2(file.path(R.home("bin"), "Rscript"),
                                  c("--vanilla", shQuote(script), shQuote(out)),
                                  stdout = TRUE, stderr = TRUE))
  list(status = if (is.null(attr(log, "status"))) 0L else attr(log, "status"), log = log,
       files = file.path(out, c("downloads-recent.db", "downloads-summary.db",
                                sprintf("downloads-%s.db", year))))
}

# The tables are spread over several files, so each file is compared with the
# rows about its own tables.
.undescribed <- function(files, rows) {
  found <- character()
  problems <- character()
  for (file in files) {
    con <- DBI::dbConnect(RSQLite::SQLite(), file)
    tables <- DBI::dbListTables(con)
    problems <- c(problems, dictionary_problems(con, rows[rows$table_name %in% tables, ]))
    DBI::dbDisconnect(con)
    found <- c(found, tables)
  }
  c(unique(problems), sprintf("%s is described but in no file", setdiff(rows$table_name, found)))
}

.dictionary_of <- function(file) {
  con <- DBI::dbConnect(RSQLite::SQLite(), file)
  on.exit(DBI::dbDisconnect(con))
  if (DBI::dbExistsTable(con, "data_dictionary")) DBI::dbReadTable(con, "data_dictionary")
}

test_that("the run publishes a description of every table and column", {
  # The daily job sets this: a missing description must not cost the day.
  skip_if(nzchar(Sys.getenv("SKIP_DICTIONARY_TEST")), "SKIP_DICTIONARY_TEST is set")
  out <- withr::local_tempdir()
  r <- .run_update(out)
  expect_equal(r$status, 0L, info = paste(r$log, collapse = "\n"))
  rows <- read_dictionary(file.path(.repo_root, "dictionary.csv"))
  expect_equal(.undescribed(r$files, rows), character(0))
  for (file in r$files) expect_equal(.dictionary_of(file), rows, info = basename(file))
  manifest <- jsonlite::read_json(file.path(out, "manifest.json"))
  expect_equal(manifest$tables$data_dictionary, nrow(rows))
  expect_equal(manifest$db_sha256, file_sha256(file.path(out, "downloads-summary.db")))
})

# With a dictionary of its own, so that a fault in dictionary.csv cannot fail it.
test_that("a dictionary that cannot be read is a warning, and the day is published without it", {
  repo <- withr::local_tempdir()
  file.copy(file.path(.repo_root, "scripts"), repo, recursive = TRUE)
  writeLines('"table_name","description"', file.path(repo, "dictionary.csv"))
  out <- withr::local_tempdir()
  r <- .run_update(out, script = file.path(repo, "scripts", "update.R"))
  expect_equal(r$status, 0L, info = paste(r$log, collapse = "\n"))
  expect_true(any(grepl("^::warning::data_dictionary not written: .*no column", r$log)))
  for (file in r$files) expect_null(.dictionary_of(file), info = basename(file))
  manifest <- jsonlite::read_json(file.path(out, "manifest.json"))
  expect_equal(manifest$tables, list(downloads_summary = 2L))
})
