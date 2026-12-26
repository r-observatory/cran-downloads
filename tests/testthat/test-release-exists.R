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

test_that("a recent file that is on the release and did not download stops the run", {
  expect_error(check_recent_pulled(TRUE, present = FALSE, status = 1L), "could not be downloaded")
  expect_error(check_recent_pulled(TRUE, present = TRUE, status = 1L), "could not be downloaded")
  expect_true(check_recent_pulled(TRUE, present = TRUE))
  expect_true(check_recent_pulled(FALSE, present = FALSE, status = 1L))
})

test_that("update.R asks before it downloads, and checks the recent file before it loads it", {
  src <- readLines(testthat::test_path("..", "..", "scripts", "update.R"))
  at <- vapply(c("RELEASED <- gh_release_exists(", 'gh_download("downloads-recent.db"',
                 "check_recent_pulled(RELEASED", "if (recent_present) {"),
               function(x) grep(x, src, fixed = TRUE)[1], integer(1))
  expect_false(anyNA(at))
  expect_false(is.unsorted(at))
})
