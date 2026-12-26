# The daily job runs the suite before the update. A column without a description
# must fail a pull request there, and never cost the day.
.workflow <- function(file) {
  yaml::read_yaml(normalizePath(file.path("..", "..", ".github", "workflows", file)))
}
.suite_step <- function(steps) {
  suite <- Filter(function(x) identical(x$run, "Rscript tests/testthat.R"), steps)
  expect_length(suite, 1L)
  suite[[1]]
}
.packages <- function(steps) {
  Filter(function(x) isTRUE(grepl("setup-r-dependencies", x$uses)), steps)[[1]]$with$packages
}

test_that("a missing description fails a pull request and not the daily run", {
  daily <- .workflow("update.yml")$jobs$update$steps
  expect_equal(.suite_step(daily)$env$SKIP_DICTIONARY_TEST, "true")

  wf <- .workflow("test.yml")
  on <- if (!is.null(wf[["on"]])) wf[["on"]] else wf[["TRUE"]]
  expect_setequal(names(on), c("pull_request", "push"))
  expect_equal(on$push$branches, "main")
  expect_null(.suite_step(wf$jobs$test$steps)$env)
  # The same packages as the daily job.
  expect_equal(.packages(wf$jobs$test$steps), .packages(daily))
})

# The publish step as GitHub runs it, against the fake release of helper-publish.R.
.publish_step <- "Publish changed shards to \"current\" release"
.shards <- c("downloads-2026.db", "downloads-2027.db", "downloads-recent.db", "downloads-summary.db")
.old <- list("downloads-2025.db" = "past year", "downloads-2026.db" = "old year",
             "downloads-recent.db" = "old recent", "downloads-summary.db" = "old summary",
             "manifest.json" = "{}")

# What update.R leaves in out/: the changed files and the manifest that names them.
.new_out <- function(changed = .shards) {
  manifest <- jsonlite::toJSON(list(changed_shards = as.list(changed)), auto_unbox = TRUE)
  c(stats::setNames(as.list(sprintf("new %s", changed)), changed),
    list("manifest.json" = as.character(manifest)))
}

test_that("the changed shards go up in order, a new year's among them, and the manifest last", {
  gh <- local_fake_gh(.old)
  r <- run_step(.publish_step, local_checkout(.new_out()))
  expect_identical(r$status, 0L)
  expect_identical(uploads(gh$calls()), c(.shards, "manifest.json"))
  expect_setequal(gh$names(), c(names(.old), "downloads-2027.db"))
  expect_equal(gh$text("downloads-2027.db"), "new downloads-2027.db")
  expect_equal(gh$text("downloads-2025.db"), "past year")
  expect_length(grep("^release create", gh$calls()), 0L)
})

test_that("a changed shard that is not on disk is a warning, and the rest goes up", {
  gh <- local_fake_gh(.old)
  files <- .new_out()
  r <- run_step(.publish_step, local_checkout(files[names(files) != "downloads-2026.db"]))
  expect_identical(r$status, 0L)
  expect_true("WARNING: downloads-2026.db listed in manifest but not present on disk" %in% r$log)
  expect_identical(uploads(gh$calls()), c(.shards[-1], "manifest.json"))
  expect_equal(gh$text("downloads-2026.db"), "old year")
})

test_that("the first run makes the release and fills it", {
  gh <- local_fake_gh(release = FALSE)
  r <- run_step(.publish_step, local_checkout(.new_out()))
  expect_identical(r$status, 0L)
  expect_length(grep("^release create current ", gh$calls()), 1L)
  expect_setequal(gh$names(), c(.shards, "manifest.json"))
})

test_that("an upload that fails takes nothing off the release and fails the job", {
  gh <- local_fake_gh(.old, fail = "upload-incoming-downloads-recent.db.part")
  r <- run_step(.publish_step, local_checkout(.new_out()))
  expect_gt(r$status, 0L)
  expect_setequal(gh$names(), c(names(.old), "downloads-2027.db"))
  expect_equal(gh$text("downloads-recent.db"), "old recent")
  expect_equal(gh$text("manifest.json"), "{}")
})

test_that("no workflow takes an old file off the release before the new one is there", {
  for (f in list.files(testthat::test_path("..", "..", ".github", "workflows"), full.names = TRUE)) {
    expect_false(any(grepl("gh release upload|--clobber", readLines(f))), info = basename(f))
  }
})
