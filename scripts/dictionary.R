# scripts/dictionary.R: data_dictionary, the table that says what every published
# table and column means. Its rows are kept in dictionary.csv. This file is the
# same in every R Observatory stream, so change it in all of them or in none.

DICTIONARY_COLUMNS <- c("table_name", "column_name", "description", "unit",
                        "null_means", "source")

# SQLite keeps this text as it is, so it also tells a table of another shape.
DICTIONARY_TABLE <- "CREATE TABLE data_dictionary (
  table_name  TEXT NOT NULL,
  column_name TEXT NOT NULL,
  description TEXT NOT NULL,
  unit        TEXT,
  null_means  TEXT,
  source      TEXT,
  PRIMARY KEY (table_name, column_name))"

# "table.column", or "table" for the row about the table itself.
dictionary_name <- function(table_name, column_name) {
  ifelse(nzchar(column_name), paste0(table_name, ".", column_name), table_name)
}

#' The rows of dictionary.csv as a data.frame of text. A row with column_name ""
#' is about the table itself. An empty unit, null_means or source is NA.
#'
#' Stops on text that is not UTF-8, a missing column, a file without rows, a row
#' with too few or too many values, an empty description, and a table or column
#' described twice.
#' Names that differ only in letter case count as the same, as they do in SQLite.
read_dictionary <- function(path) {
  file <- basename(path)
  lines <- readLines(path, encoding = "UTF-8", warn = FALSE)
  bad <- which(!validUTF8(lines))
  if (length(bad)) stop(file, " is not UTF-8 on line ", toString(bad))

  # read.csv drops a surplus empty value without a word, and a comma outside
  # quotes makes one. NA is a line inside a quoted text, 0 a blank one.
  text <- textConnection(lines, encoding = "UTF-8")
  on.exit(close(text))
  values <- utils::count.fields(text, sep = ",", quote = "\"", comment.char = "",
                                blank.lines.skip = FALSE)
  bad <- which(!values %in% c(NA, 0L, values[1]))
  if (length(bad)) stop(file, " has too few or too many values on line ", toString(bad))

  rows <- utils::read.csv(text = lines, colClasses = "character", na.strings = character(),
                          encoding = "UTF-8", check.names = FALSE)
  lacking <- setdiff(DICTIONARY_COLUMNS, names(rows))
  if (length(lacking)) stop(file, " has no column ", toString(lacking))
  if (!nrow(rows)) stop(file, " has no rows")
  rows <- rows[DICTIONARY_COLUMNS]

  blank <- function(x) !grepl("[^[:space:]]", x)
  name <- dictionary_name(rows$table_name, rows$column_name)
  empty <- blank(rows$description)
  if (any(empty)) stop(file, " has no description for ", toString(name[empty]))
  again <- duplicated(tolower(name))
  if (any(again)) stop(file, " describes ", toString(name[again]), " more than once")

  for (field in c("unit", "null_means", "source")) {
    rows[[field]][blank(rows[[field]])] <- NA_character_
  }
  rows
}

#' Make the table data_dictionary hold `rows`. Returns, invisibly, whether that
#' changed the database: when the table is there with the same rows in the same
#' order, nothing is written and the answer is FALSE. A write that fails leaves
#' the table as it was. The write is a transaction of its own, so this cannot run
#' inside an open one.
write_dictionary <- function(con, rows) {
  rows <- rows[DICTIONARY_COLUMNS]
  held <- DBI::dbGetQuery(con, "SELECT sql FROM sqlite_master WHERE name = 'data_dictionary'")$sql
  if (identical(held, DICTIONARY_TABLE)) {
    stored <- DBI::dbGetQuery(con, "SELECT * FROM data_dictionary ORDER BY rowid")
    if (identical(as.list(stored), as.list(rows))) return(invisible(FALSE))
  }
  DBI::dbWithTransaction(con, {
    DBI::dbExecute(con, "DROP TABLE IF EXISTS data_dictionary")
    DBI::dbExecute(con, DICTIONARY_TABLE)
    DBI::dbAppendTable(con, "data_dictionary", rows)
  })
  invisible(TRUE)
}

#' What is wrong with `rows` as the description of the database behind `con`, one
#' line per fault: a table without a row of its own, a column without a
#' description, and a description of something that is not published.
#' `ignore` names the tables that are in the database but are not published.
#' data_dictionary itself needs no description.
dictionary_problems <- function(con, rows, ignore = character()) {
  columns <- DBI::dbGetQuery(con, "
    SELECT t.name AS table_name, c.name AS column_name
      FROM sqlite_master t, pragma_table_info(t.name) c
     WHERE t.type = 'table' AND t.name NOT LIKE 'sqlite_%'
     ORDER BY t.name, c.cid")
  columns <- columns[!columns$table_name %in% c(ignore, "data_dictionary"), ]
  tables <- unique(columns$table_name)
  columns <- dictionary_name(columns$table_name, columns$column_name)
  described <- dictionary_name(rows$table_name, rows$column_name)
  c(sprintf("%s has no row of its own", setdiff(tables, described)),
    sprintf("%s has no description", setdiff(columns, described)),
    sprintf("%s is described but not published", setdiff(described, c(tables, columns))))
}
