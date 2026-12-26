# A run that takes a failed request for "no release" starts over, and publishes a
# recent window and totals that lack days. .gh() answers from two vectors, one
# for `gh api` and one for `gh release view`; the last answer stands from then on.
.gh <- function(api, view = "release not found") {
  asked <- new.env()
  asked$api <- asked$release <- 0L
  list(asked = asked, ask = function(args) {
    kind <- args[1]
    assign(kind, asked[[kind]] + 1L, envir = asked)
    out <- if (kind == "api") api[min(asked$api, length(api))] else view
    list(status = if (out %in% c("HTTP/2.0 200 OK", "HTTP/2 200", "a draft")) 0L else 1L, output = out)
  })
}

test_that("the HTTP status says whether the release exists", {
  expect_true(gh_release_exists(.gh("HTTP/2.0 200 OK")$ask, "o/r", wait = 0))
  expect_true(gh_release_exists(.gh("HTTP/2 200")$ask, "o/r", wait = 0))
  expect_false(gh_release_exists(.gh("HTTP/2.0 404 Not Found")$ask, "o/r", wait = 0))
  expect_true(gh_release_exists(.gh("HTTP/2.0 404 Not Found", "a draft")$ask, "o/r", wait = 0))
})

test_that("a failed request is asked again, and stops the run when it keeps failing", {
  g <- .gh(c("HTTP/2.0 502 Bad Gateway", "HTTP/2.0 200 OK"))
  expect_true(gh_release_exists(g$ask, "o/r", wait = 0))
  expect_equal(g$asked$api, 2L)
  for (answer in c("HTTP/2.0 502 Bad Gateway", "HTTP/2.0 403 rate limit exceeded",
                   "error connecting to api.github.com")) {
    g <- .gh(answer)
    expect_error(gh_release_exists(g$ask, "o/r", wait = 0), "could not tell whether")
    expect_equal(g$asked$api, 3L)
  }
})

# check_recent_pulled() with a release that lists `assets`; NULL when it cannot be listed.
.recent <- function(present, status, assets = NULL, released = TRUE) {
  check_recent_pulled(released, present, status, "o/r", function() {
    if (is.null(assets)) release_asset_names("HTTP 503: Service Unavailable", 1L) else assets
  })
}

test_that("a recent file that is on the release and did not download stops the run", {
  assets <- c("downloads-2026.db", "downloads-recent.db", "manifest.json")
  for (present in c(FALSE, TRUE)) {
    expect_error(.recent(present, 1L, assets),
                 "is on the release but could not be downloaded \\(gh exit 1\\).*Run the workflow again")
  }
})

test_that("a recent file that is not on the release stops the run and says how to put it back", {
  expect_error(.recent(FALSE, 1L, c("downloads-2026.db", "manifest.json")),
               "downloads-recent.db is not on the release.*the README says how")
  # An earlier run stopped between deleting the old file and renaming the new one.
  temp <- "incoming-downloads-recent.db.part"
  err <- tryCatch(.recent(FALSE, 1L, c("downloads-2026.db", temp)), error = conditionMessage)
  expect_match(err, paste("is not on the release, but", temp, "is"), fixed = TRUE)
  expect_match(err, "gh api -X PATCH repos/o/r/releases/assets/", fixed = TRUE)
  expect_match(err, "-f name=downloads-recent.db", fixed = TRUE)
})

test_that("the run stops without the recent file also when the release cannot be listed", {
  expect_error(.recent(FALSE, 1L), "could not be downloaded \\(gh exit 1\\), nor could the files")
})

test_that("a recent file that downloaded, or no release yet, passes without asking for a list", {
  ask <- function() stop("the release was listed")
  expect_true(check_recent_pulled(TRUE, present = TRUE, status = 0L, "o/r", ask))
  expect_true(check_recent_pulled(FALSE, present = FALSE, status = 1L, "o/r", ask))
})

test_that("the name an unfinished publish leaves is the one publish.R gives it", {
  publish <- new.env()
  sys.source(testthat::test_path("..", "..", "scripts", "publish.R"), envir = publish)
  expect_equal(publish$publish_temp_name("downloads-recent.db"), RECENT_TEMP_NAME)
})

test_that("update.R asks before it downloads, and checks the recent file before it loads it", {
  src <- readLines(testthat::test_path("..", "..", "scripts", "update.R"))
  at <- vapply(c("RELEASED <- gh_release_exists(", 'gh_download("downloads-recent.db"',
                 "check_recent_pulled(RELEASED, recent_present, recent_status, PUBLISH_REPO, gh_release_assets)",
                 "if (recent_present) {"),
               function(x) grep(x, src, fixed = TRUE)[1], integer(1))
  expect_false(anyNA(at))
  expect_false(is.unsorted(at))
})
