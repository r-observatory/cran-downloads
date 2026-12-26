# scripts/dictionary.R: reading dictionary.csv, writing data_dictionary and
# comparing the two with a database. Like that file, the same in every stream.
if (!exists("read_dictionary", mode = "function")) {
  source(normalizePath(file.path("..", "..", "scripts", "dictionary.R")))
}

.dictionary_header <- '"table_name","column_name","description","unit","null_means","source"'

.dictionary_file <- function(..., header = .dictionary_header, env = parent.frame()) {
  path <- withr::local_tempfile(fileext = ".csv", .local_envir = env)
  writeLines(c(header, ...), path, useBytes = TRUE)
  path
}

.dictionary_rows <- function(table_name, column_name, description = "What it holds.") {
  data.frame(table_name = table_name, column_name = column_name, description = description,
             unit = NA_character_, null_means = NA_character_, source = "CRAN",
             stringsAsFactors = FALSE)
}

.dictionary_db <- function(env = parent.frame()) {
  con <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  withr::defer(DBI::dbDisconnect(con), envir = env)
  DBI::dbExecute(con, "CREATE TABLE checks (id INTEGER PRIMARY KEY AUTOINCREMENT, status TEXT)")
  DBI::dbExecute(con, "CREATE TABLE state (seen TEXT)")
  con
}

test_that("read_dictionary gives the rows as text, with an empty unit, null_means or source as NA", {
  path <- .dictionary_file('"checks","","One row per check.","","",""',
                           '"checks","n","Says ""how many"",\nin 1,000s.","lines","not known","CRAN"')
  got <- read_dictionary(path)
  expect_equal(names(got), c("table_name", "column_name", "description", "unit",
                             "null_means", "source"))
  expect_equal(got$column_name, c("", "n"))
  expect_equal(got$description, c("One row per check.", "Says \"how many\",\nin 1,000s."))
  expect_equal(got$unit, c(NA, "lines"))
  expect_equal(got$null_means, c(NA, "not known"))
  expect_equal(got$source, c(NA, "CRAN"))
})

test_that("read_dictionary keeps text outside ASCII, whatever the locale", {
  withr::local_locale(LC_CTYPE = "C")
  path <- .dictionary_file("\"checks\",\"\",\"Na\u00efve \u2265 1.\",\"\",\"\",\"\"")
  expect_identical(read_dictionary(path)$description, "Na\u00efve \u2265 1.")
})

test_that("read_dictionary stops on a file that would lose or garble a description", {
  row <- '"checks","n","How many.","","",""'
  expect_error(read_dictionary(.dictionary_file('"checks","n","How many."',
                                                header = '"table_name","column_name","description"')),
               "no column unit, null_means, source")
  expect_error(read_dictionary(.dictionary_file()), "has no rows")
  expect_error(read_dictionary(.dictionary_file(row, '"checks","status"," ","","",""')),
               "no description for checks.status")
  expect_error(read_dictionary(.dictionary_file(row, '"Checks","N","Again.","","",""')),
               "describes Checks.N more than once")
  others <- sprintf('"checks","%s","Text.","","",""', letters[1:6])
  wrong_count <- "too few or too many values on line 8"
  expect_error(read_dictionary(.dictionary_file(others, '"checks","status","Short.","",""')),
               wrong_count)
  expect_error(read_dictionary(.dictionary_file(others, '"checks","status",No quotes, so 7.,"","",""')),
               wrong_count)
  # A quote that is never closed runs to the end of the file.
  expect_error(read_dictionary(.dictionary_file(others, '"checks","status","Not closed,"","",""')),
               "too few or too many values on line 9")
  expect_error(read_dictionary(.dictionary_file(row, "\"checks\",\"status\",\"Na\xefve.\",\"\",\"\",\"\"")),
               "not UTF-8 on line 3")
})

test_that("write_dictionary replaces the table with the rows it is given", {
  con <- .dictionary_db()
  write_dictionary(con, .dictionary_rows("checks", c("", "id", "gone")))
  rows <- .dictionary_rows("checks", c("", "id", "status"), "Na\u00efve.")
  write_dictionary(con, rows)
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
  expect_equal(DBI::dbGetQuery(con, "SELECT name FROM pragma_table_info('data_dictionary')
    WHERE pk > 0 ORDER BY pk")$name, c("table_name", "column_name"))
})

test_that("write_dictionary touches the file only when a row or the table's shape changed", {
  path <- withr::local_tempfile(fileext = ".db")
  con <- DBI::dbConnect(RSQLite::SQLite(), path)
  withr::defer(DBI::dbDisconnect(con))
  rows <- .dictionary_rows("checks", c("", "id"), "Na\u00efve.")
  expect_true(write_dictionary(con, rows))
  before <- tools::md5sum(path)
  expect_false(write_dictionary(con, rows))
  expect_equal(tools::md5sum(path), before)

  rows$description[2] <- "Another text."
  expect_true(write_dictionary(con, rows))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
  expect_true(write_dictionary(con, rows[1, ]))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows[1, ])

  # The same rows in a table without its key.
  DBI::dbExecute(con, "DROP TABLE data_dictionary")
  DBI::dbWriteTable(con, "data_dictionary", rows)
  expect_true(write_dictionary(con, rows))
  expect_false(write_dictionary(con, rows))
})

test_that("a write that fails leaves the table as it was", {
  con <- .dictionary_db()
  rows <- .dictionary_rows("checks", c("", "id"))
  write_dictionary(con, rows)
  expect_error(write_dictionary(con, .dictionary_rows("checks", c("status", "status"))))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
})

test_that("dictionary_problems names what is missing and what describes nothing", {
  con <- .dictionary_db()
  all <- .dictionary_rows(c("checks", "checks", "checks", "state", "state"),
                          c("", "id", "status", "", "seen"))
  expect_equal(dictionary_problems(con, all), character(0))
  write_dictionary(con, all)
  expect_equal(dictionary_problems(con, all), character(0))

  rows <- .dictionary_rows(c("checks", "checks", "other"), c("id", "flavor", ""))
  expect_equal(dictionary_problems(con, rows),
               c("checks has no row of its own", "state has no row of its own",
                 "checks.status has no description", "state.seen has no description",
                 "checks.flavor is described but not published",
                 "other is described but not published"))
})

test_that("a table in ignore needs no description and may not have one", {
  con <- .dictionary_db()
  rows <- .dictionary_rows("checks", c("", "id", "status"))
  expect_equal(dictionary_problems(con, rows, ignore = "state"), character(0))
  expect_equal(dictionary_problems(con, rbind(rows, .dictionary_rows("state", "seen")),
                                   ignore = "state"),
               "state.seen is described but not published")
})
