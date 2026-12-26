# scripts/publish.R against a fake gh on PATH that keeps a release in a
# directory and logs every call (helper-publish.R).

if (!exists("publish_release", mode = "function")) {
  .candidates <- c(
    file.path(getwd(), "scripts", "publish.R"),
    file.path(getwd(), "..", "..", "scripts", "publish.R")
  )
  .pub <- .candidates[file.exists(.candidates)]
  if (length(.pub)) source(normalizePath(.pub[1]))
}

PUB_DB  <- "counts.db"
PUB_MAN <- "manifest.json"
PUB_NEW <- "counts-2027.db"
PUB_DB_TEMP  <- "incoming-counts.db.part"
PUB_MAN_TEMP <- "incoming-manifest.json.part"
PUB_NEW_TEMP <- "incoming-counts-2027.db.part"

# An out dir holding this run's database, manifest and first file of a new year.
local_out <- function(env = parent.frame()) {
  out <- file.path(withr::local_tempdir(.local_envir = env), "out")
  dir.create(out)
  writeBin(charToRaw("new database"), file.path(out, PUB_DB))
  writeBin(charToRaw("{\"new\": true}"), file.path(out, PUB_MAN))
  writeBin(charToRaw("new year"), file.path(out, PUB_NEW))
  out
}

OLD_RELEASE <- list("counts.db" = "old database", "manifest.json" = "{\"old\": true}")

no_pause <- function(n) invisible(NULL)
with_log <- function(expr) {
  seen <- new.env()
  seen$msgs <- character(0)
  status <- withCallingHandlers(expr, message = function(m) {
    seen$msgs <- c(seen$msgs, conditionMessage(m))
    invokeRestart("muffleMessage")
  })
  list(status = status, log = paste(seen$msgs, collapse = ""))
}
publish <- function(out, tag = "current", files = c(PUB_DB, PUB_MAN), ...) {
  with_log(publish_release(out, repo = PUB_REPO, tag = tag, files = files, pause = no_pause, ...))
}
finish <- function(tag = "current", ...) {
  with_log(finish_release(repo = PUB_REPO, tag = tag, pause = no_pause, ...))
}

id_call     <- function(tag = "current") sprintf("api -i repos/%s/releases/tags/%s --jq .id", PUB_REPO, tag)
list_call   <- sprintf("api --paginate repos/%s/releases/77/assets?per_page=100 --jq %s",
                       PUB_REPO, PUBLISH_ASSET_JQ)
asset_api   <- function(id) sprintf("repos/%s/releases/assets/%s", PUB_REPO, id)
upload_call <- function(out, temp, tag = "current") {
  sprintf("release upload %s %s --repo %s", tag, file.path(out, "publish", temp), PUB_REPO)
}
delete_call <- function(id) paste("api -X DELETE", asset_api(id))
rename_call <- function(id, name) sprintf("api -X PATCH %s -f name=%s", asset_api(id), name)
writes <- function(calls) grep("^release upload | -X (DELETE|PATCH) ", calls, value = TRUE)

test_that("no download pattern in use matches a temporary name", {
  expect_equal(publish_temp_name(PUB_DB), PUB_DB_TEMP)
  expect_equal(publish_temp_name(PUB_MAN), PUB_MAN_TEMP)
  expect_equal(publish_temp_name(PUB_NEW), PUB_NEW_TEMP)
  patterns <- c(PUB_DB, PUB_MAN, PUB_NEW, "*.db", "*.json", "counts*", "counts.db*", "counts-*.db",
                "manifest*")
  for (p in patterns) {
    expect_false(any(grepl(utils::glob2rx(p), c(PUB_DB_TEMP, PUB_MAN_TEMP, PUB_NEW_TEMP))), label = p)
  }
})

test_that("each file is uploaded and verified before the old asset is deleted and the upload renamed", {
  gh <- local_fake_gh(OLD_RELEASE)
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 0L)
  expect_identical(gh$calls(), c(
    id_call(),
    list_call,
    upload_call(out, PUB_DB_TEMP),
    list_call,
    delete_call(501),
    rename_call(503, PUB_DB),
    list_call,
    upload_call(out, PUB_MAN_TEMP),
    list_call,
    delete_call(502),
    rename_call(504, PUB_MAN),
    list_call))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$id(PUB_DB), "503")
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text(PUB_MAN), "{\"new\": true}")
  expect_false(dir.exists(file.path(out, "publish")))
})

# cran-subjects' run of 2026-11-25: deleting the old manifest answered HTTP 500, and the upload that
# deleted both old assets first had already removed the database, which no later run could read back.
test_that("a manifest whose old asset cannot be deleted leaves the database on the release", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "DELETE-502")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, PUB_MAN_TEMP))
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text(PUB_MAN), "{\"old\": true}")
  expect_match(r$log, paste("gh api -X DELETE", asset_api(502)), fixed = TRUE)
})

test_that("a release with no assets yet gets both files with nothing deleted", {
  gh <- local_fake_gh()
  out <- local_out()
  expect_identical(publish(out)$status, 0L)
  expect_identical(writes(gh$calls()), c(
    upload_call(out, PUB_DB_TEMP), rename_call(501, PUB_DB),
    upload_call(out, PUB_MAN_TEMP), rename_call(502, PUB_MAN)))
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("another release takes the files it is given under its own tag", {
  gh <- local_fake_gh(OLD_RELEASE)
  out <- local_out()
  r <- publish(out, tag = "snapshot-2026-11", files = c(PUB_DB, PUB_MAN, PUB_NEW))
  expect_identical(r$status, 0L)
  expect_identical(gh$calls()[1], id_call("snapshot-2026-11"))
  expect_identical(writes(gh$calls()), c(
    upload_call(out, PUB_DB_TEMP, "snapshot-2026-11"), delete_call(501), rename_call(503, PUB_DB),
    upload_call(out, PUB_MAN_TEMP, "snapshot-2026-11"), delete_call(502), rename_call(504, PUB_MAN),
    upload_call(out, PUB_NEW_TEMP, "snapshot-2026-11"), rename_call(505, PUB_NEW)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, PUB_NEW))
  expect_equal(gh$text(PUB_NEW), "new year")
})

test_that("a failed upload deletes nothing", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "upload")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_identical(writes(gh$calls()), upload_call(out, PUB_DB_TEMP))
  expect_equal(gh$id(PUB_DB), "501")
  expect_equal(gh$text(PUB_DB), "old database")
  expect_match(r$log, "counts.db was not touched", fixed = TRUE)
})

# Left on the release, the next run could take it for a whole file and put it in place.
test_that("an upload that does not match the local file is removed, and the old file stays", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "upload-short")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_identical(writes(gh$calls()), c(upload_call(out, PUB_DB_TEMP), delete_call(503)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "old database")
  expect_match(r$log, "counts.db was not touched", fixed = TRUE)

  gh <- local_fake_gh(OLD_RELEASE, fail = c("upload-short", "DELETE"))
  r <- publish(local_out(), files = PUB_NEW)
  expect_identical(r$status, 1L)
  expect_match(r$log, paste("gh api -X DELETE", asset_api(503)), fixed = TRUE)
})

test_that("a failed rename after the delete leaves the upload on the release and gives the recovery command", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "PATCH")
  out <- local_out()
  summary <- file.path(dirname(out), "summary.md")
  r <- publish(out, summary_path = summary)
  expect_identical(r$status, 1L)
  w <- writes(gh$calls())
  # Upload, delete, then the rename tried three times; the manifest is not begun.
  expect_identical(w, c(upload_call(out, PUB_DB_TEMP), delete_call(501),
                        rep(rename_call(503, PUB_DB), 3L)))
  expect_setequal(gh$names(), c(PUB_DB_TEMP, PUB_MAN))
  expect_equal(gh$text(PUB_DB_TEMP), "new database")
  expect_equal(gh$text(PUB_MAN), "{\"old\": true}")
  fix <- sprintf("gh api -X PATCH %s -f name=%s", asset_api(503), PUB_DB)
  expect_match(r$log, fix, fixed = TRUE)
  expect_match(r$log, "holds the full file", fixed = TRUE)
  expect_true(any(grepl(fix, readLines(summary), fixed = TRUE)))
})

test_that("a rename the release does not show gives the recovery command", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "PATCH-noop")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_setequal(gh$names(), c(PUB_DB_TEMP, PUB_MAN))
  expect_match(r$log, sprintf("gh api -X PATCH %s -f name=%s", asset_api(503), PUB_DB),
               fixed = TRUE)
})

test_that("a rename reported as failed that the release shows as done is a finished swap", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "PATCH-lost")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text(PUB_MAN), "{\"new\": true}")
})

test_that("a delete reported as failed that the release shows as done is a finished swap", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "DELETE-lost")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 0L)
  expect_identical(writes(gh$calls()), c(
    upload_call(out, PUB_DB_TEMP), delete_call(501), rename_call(503, PUB_DB),
    upload_call(out, PUB_MAN_TEMP), delete_call(502), rename_call(504, PUB_MAN)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("a failed delete leaves the upload on the release and names both commands", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "DELETE")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_identical(writes(gh$calls()), c(upload_call(out, PUB_DB_TEMP), delete_call(501)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, PUB_DB_TEMP))
  expect_equal(gh$text(PUB_DB), "old database")
  expect_match(r$log, paste("gh api -X DELETE", asset_api(501)), fixed = TRUE)
  expect_match(r$log, sprintf("gh api -X PATCH %s -f name=%s", asset_api(503), PUB_DB),
               fixed = TRUE)
})

test_that("an upload left beside its final asset is removed before the new upload", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("incoming-counts.db.part" = "stale")))
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 0L)
  expect_identical(writes(gh$calls())[1:4], c(
    delete_call(503), upload_call(out, PUB_DB_TEMP), delete_call(501), rename_call(504, PUB_DB)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("an upload left without its final asset stops the run before any write", {
  gh <- local_fake_gh(list("manifest.json" = "{\"old\": true}",
                           "incoming-counts.db.part" = "only copy"))
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_length(writes(gh$calls()), 0L)
  expect_equal(gh$text(PUB_DB_TEMP), "only copy")
  expect_match(r$log, "Nothing was changed", fixed = TRUE)
  expect_match(r$log, sprintf("gh api -X PATCH %s -f name=%s", asset_api(502), PUB_DB),
               fixed = TRUE)
})

# On 1 January the new year's file has no old one. If its first upload broke off, the next run must
# not wait for a person: what is left of the upload holds nothing.
test_that("a half made upload left without its final asset is removed and never offered as the file", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("incoming-counts-2027.db.part" = "new y")),
                      states = list("incoming-counts-2027.db.part" = "starter"))
  out <- local_out()
  r <- publish(out, files = c(PUB_NEW, PUB_MAN))
  expect_identical(r$status, 0L)
  expect_identical(writes(gh$calls()), c(
    delete_call(503), upload_call(out, PUB_NEW_TEMP), rename_call(504, PUB_NEW),
    upload_call(out, PUB_MAN_TEMP), delete_call(502), rename_call(505, PUB_MAN)))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, PUB_NEW))
  expect_equal(gh$text(PUB_NEW), "new year")
  expect_match(r$log, "an unfinished upload", fixed = TRUE)
})

test_that("a new file whose upload broke off goes up with the next run", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "upload-half")
  files <- c(PUB_NEW, PUB_DB, PUB_MAN)
  expect_identical(publish(local_out(), files = files)$status, 1L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, PUB_NEW_TEMP))
  expect_equal(gh$text(PUB_DB), "old database")
  gh$fail(character(0))
  expect_identical(publish(local_out(), files = files)$status, 0L)
  expect_setequal(gh$names(), files)
  expect_equal(gh$text(PUB_NEW), "new year")
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("a leftover that is gone already when it is deleted does not stop the run", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("incoming-counts.db.part" = "stale")), fail = "DELETE-lost")
  expect_identical(publish(local_out())$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("a leftover that cannot be deleted stops the run and names the command", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("incoming-counts.db.part" = "stale")), fail = "DELETE")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_identical(writes(gh$calls()), delete_call(503))
  expect_match(r$log, paste("gh api -X DELETE", asset_api(503)), fixed = TRUE)
})

# Which files a run publishes can change from one day to the next: after New Year no run touches the
# old year's file, and nobody would hear that it is missing.
test_that("a leftover of a file this run does not publish counts as well", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("incoming-counts-2026.db.part" = "only copy")))
  r <- publish(local_out())
  expect_identical(r$status, 1L)
  expect_length(writes(gh$calls()), 0L)
  expect_match(r$log, sprintf("gh api -X PATCH %s -f name=counts-2026.db", asset_api(503)), fixed = TRUE)

  gh <- local_fake_gh(c(OLD_RELEASE, list("counts-2026.db" = "last year",
                                          "incoming-counts-2026.db.part" = "stale")))
  expect_identical(publish(local_out())$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, "counts-2026.db"))
  expect_equal(gh$text("counts-2026.db"), "last year")
})

test_that("a listing that is late is asked for again", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "late")
  out <- local_out()
  r <- publish(out)
  expect_identical(r$status, 0L)
  expect_identical(writes(gh$calls()), c(
    upload_call(out, PUB_DB_TEMP), delete_call(501), rename_call(503, PUB_DB),
    upload_call(out, PUB_MAN_TEMP), delete_call(502), rename_call(504, PUB_MAN)))
  # The first one, and two after each upload and each rename.
  expect_length(grep("^api --paginate", gh$calls()), 9L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_MAN), "{\"new\": true}")
})

test_that("a listing that stays late deletes nothing", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "late")
  out <- local_out()
  r <- publish(out, attempts = 1L)
  expect_identical(r$status, 1L)
  expect_identical(writes(gh$calls()), upload_call(out, PUB_DB_TEMP))
  expect_equal(gh$text(PUB_DB), "old database")
})

test_that("a file that fails leaves the ones after it as they were, and the next run finishes", {
  gh <- local_fake_gh(c(OLD_RELEASE, list("totals.db" = "old totals")),
                      fail = "upload-incoming-totals.db.part")
  files <- c(PUB_DB, "totals.db", PUB_MAN)
  run <- function() {
    out <- local_out()
    writeBin(charToRaw("new totals"), file.path(out, "totals.db"))
    publish(out, files = files)
  }
  expect_identical(run()$status, 1L)
  expect_setequal(gh$names(), files)
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text("totals.db"), "old totals")
  expect_equal(gh$text(PUB_MAN), "{\"old\": true}")
  gh$fail(character(0))
  expect_identical(run()$status, 0L)
  expect_setequal(gh$names(), files)
  expect_equal(gh$text("totals.db"), "new totals")
  expect_equal(gh$text(PUB_MAN), "{\"new\": true}")
})

# The files of cran-downloads are 5.6 GB together, and its runner has room for them once.
test_that("only the file on its way has a second copy on disk", {
  gh <- local_fake_gh(OLD_RELEASE)
  expect_identical(publish(local_out(), files = c(PUB_NEW, PUB_DB, PUB_MAN))$status, 0L)
  expect_identical(gh$staged(), c(PUB_NEW_TEMP, PUB_DB_TEMP, PUB_MAN_TEMP))
})

test_that("a release whose assets cannot be listed is left alone", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "list")
  r <- publish(local_out())
  expect_identical(r$status, 1L)
  expect_length(writes(gh$calls()), 0L)
  expect_match(r$log, "could not list the release assets", fixed = TRUE)
})

test_that("a missing output file or repository stops the run before gh is called", {
  gh <- local_fake_gh(OLD_RELEASE)
  out <- local_out()
  expect_identical(publish(out, files = character(0))$status, 1L)
  expect_identical(suppressMessages(
    publish_release(out, repo = "", tag = "current", files = PUB_DB, pause = no_pause)), 1L)
  unlink(file.path(out, PUB_MAN))
  r <- publish(out)
  expect_identical(r$status, 1L)
  expect_match(r$log, "manifest.json", fixed = TRUE)
  expect_length(gh$calls(), 0L)
})

test_that("a request for the release that fails is made again, and one that does not exist stops the run", {
  gh <- local_fake_gh(OLD_RELEASE, fail = "release-once")
  expect_identical(publish(local_out())$status, 0L)
  expect_identical(gh$calls()[1:3], c(id_call(), id_call(), list_call))

  gh <- local_fake_gh(release = FALSE)
  r <- publish(local_out())
  expect_identical(r$status, 1L)
  expect_identical(gh$calls(), id_call())
  expect_match(r$log, "there is no release 'current'", fixed = TRUE)
})

# ---- finishing what an earlier run left undone ----

# Such a run deleted the old file and stopped before it renamed the new one.
LEFT_RELEASE <- list("manifest.json" = "{\"old\": true}", "incoming-counts.db.part" = "whole database")

test_that("a whole upload left without its final asset is put in place, and nothing else is touched", {
  gh <- local_fake_gh(LEFT_RELEASE)
  r <- finish()
  expect_identical(r$status, 0L)
  expect_identical(gh$calls(), c(id_call(), list_call, rename_call(502, PUB_DB), list_call))
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "whole database")
  expect_match(r$log, "incoming-counts.db.part (asset 502), left by an earlier run, is now counts.db",
               fixed = TRUE)
})

test_that("every such upload is put in place, whatever its file, and the publish then goes on", {
  gh <- local_fake_gh(c(LEFT_RELEASE, list("incoming-counts-2026.db.part" = "last year",
                                           "incoming-counts-2027.db.part" = "this year")))
  expect_identical(finish()$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, "counts-2026.db", PUB_NEW))
  expect_equal(gh$text("counts-2026.db"), "last year")
  expect_equal(gh$text(PUB_NEW), "this year")
  expect_identical(publish(local_out())$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN, "counts-2026.db", PUB_NEW))
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text("counts-2026.db"), "last year")
})

test_that("a run that stopped at its rename is finished by the next one", {
  for (files in list(c(PUB_DB, PUB_MAN), c(PUB_MAN, PUB_DB), c(PUB_NEW, PUB_MAN))) {
    gh <- local_fake_gh(OLD_RELEASE, fail = "PATCH")
    expect_identical(publish(local_out(), files = files)$status, 1L)
    expect_false(files[1] %in% gh$names())
    gh$fail(character(0))
    expect_identical(finish()$status, 0L)
    expect_setequal(gh$names(), union(c(PUB_DB, PUB_MAN), files[1]))
    expect_match(gh$text(files[1]), "new", fixed = TRUE)
  }
})

test_that("with no release yet, or nothing left, it ends at once without a word", {
  gh <- local_fake_gh(release = FALSE)
  expect_identical(finish(), list(status = 0L, log = ""))
  expect_identical(gh$calls(), id_call())

  gh <- local_fake_gh(OLD_RELEASE)
  expect_identical(finish("snapshot-2026-11"), list(status = 0L, log = ""))
  expect_identical(gh$calls(), c(id_call("snapshot-2026-11"), list_call))
})

# The next publish removes these, except the last pair: nobody can tell which of the two is right.
test_that("an unfinished upload, an empty one, one whose file is in place and one of two are left alone", {
  left <- function(release, ...) {
    gh <- local_fake_gh(release, ...)
    before <- gh$names()
    expect_identical(finish(), list(status = 0L, log = ""))
    expect_length(writes(gh$calls()), 0L)
    expect_identical(gh$names(), before)
  }
  left(LEFT_RELEASE, states = list("incoming-counts.db.part" = "starter"))
  left(list("manifest.json" = "{}", "incoming-counts.db.part" = ""))
  left(c(OLD_RELEASE, list("incoming-counts.db.part" = "stale")))
  left(c(LEFT_RELEASE, LEFT_RELEASE[2]))
})

test_that("an empty upload left without its final asset does not stop the publish", {
  gh <- local_fake_gh(list("manifest.json" = "{}", "incoming-counts.db.part" = ""))
  expect_identical(publish(local_out())$status, 0L)
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
})

test_that("a file that cannot be put in place fails the step, with the command", {
  for (op in c("PATCH", "PATCH-noop")) {
    gh <- local_fake_gh(LEFT_RELEASE, fail = op)
    summary <- withr::local_tempfile()
    r <- finish(summary_path = summary)
    expect_identical(r$status, 1L)
    expect_identical(unique(writes(gh$calls())), rename_call(502, PUB_DB))
    expect_equal(gh$text(PUB_DB_TEMP), "whole database")
    fix <- sprintf("gh api -X PATCH %s -f name=%s", asset_api(502), PUB_DB)
    expect_match(r$log, fix, fixed = TRUE)
    expect_true(any(grepl(fix, readLines(summary), fixed = TRUE)))
  }
})

test_that("the listing decides whether the file is in place", {
  for (op in c("PATCH-lost", "PATCH-once", "late")) {
    gh <- local_fake_gh(LEFT_RELEASE, fail = op)
    expect_identical(finish()$status, 0L)
    expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  }
})

# Taken for "no release yet" or "nothing left", it would let the run go on without the file.
test_that("a request that fails is made again, and is never taken for a release without leftovers", {
  for (op in c("release-once", "list-once")) {
    gh <- local_fake_gh(LEFT_RELEASE, fail = op)
    expect_identical(finish()$status, 0L)
    expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  }
  for (op in c("release", "release-502", "list")) {
    gh <- local_fake_gh(LEFT_RELEASE, fail = op)
    r <- finish()
    expect_identical(r$status, 1L)
    expect_length(writes(gh$calls()), 0L)
    expect_match(r$log, "could not (read the id of release 'current'|list the release assets)")
  }
  expect_identical(suppressMessages(finish_release(repo = "", tag = "current", pause = no_pause)), 1L)
})

test_that("gh_cli passes each argument through intact and reports the exit status", {
  bin <- withr::local_tempdir()
  writeLines(c("#!/bin/sh", "for a in \"$@\"; do printf '%s\\n' \"$a\"; done",
               "exit ${FAKE_GH_STATUS:-0}"), file.path(bin, "gh"))
  Sys.chmod(file.path(bin, "gh"), "0755")
  withr::local_path(bin, action = "prefix")
  args <- c("api", "--paginate", "repos/x/y/releases/1/assets?per_page=100",
            "--jq", PUBLISH_ASSET_JQ)
  r <- gh_cli(args)
  expect_identical(r$status, 0L)
  expect_identical(r$out, args)
  withr::local_envvar(FAKE_GH_STATUS = "3")
  expect_identical(gh_cli("x")$status, 3L)
})

# The script as the workflow runs it, from the repository root.
run_publish_script <- function(out, ..., repo = PUB_REPO) {
  root <- normalizePath(test_path("..", ".."))
  withr::local_dir(root)
  withr::local_envvar(GH_REPO = repo, GITHUB_STEP_SUMMARY = "")
  res <- suppressWarnings(system2(file.path(R.home("bin"), "Rscript"),
                                  c("scripts/publish.R", shQuote(c(out, ...))),
                                  stdout = TRUE, stderr = TRUE))
  status <- attr(res, "status")
  list(status = if (is.null(status)) 0L else as.integer(status), output = paste(res, collapse = "\n"))
}

test_that("the script puts the files on the release it is given and exits 0", {
  gh <- local_fake_gh(OLD_RELEASE)
  r <- run_publish_script(local_out(), "current", PUB_DB, PUB_MAN)
  expect_identical(r$status, 0L)
  expect_identical(gh$calls()[1], id_call())
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))
  expect_equal(gh$text(PUB_DB), "new database")
  expect_equal(gh$text(PUB_MAN), "{\"new\": true}")
})

test_that("the script does nothing unless it is given a release, and a file to publish", {
  gh <- local_fake_gh(OLD_RELEASE)
  for (args in list("out", c("out", "current"), "--finish", c("--finish", ""),
                    c("--finish", "current", PUB_DB))) {
    r <- do.call(run_publish_script, as.list(args))
    expect_identical(r$status, 2L)
    expect_match(r$output, "scripts/publish.R OUT_DIR TAG FILE", fixed = TRUE)
    expect_match(r$output, "scripts/publish.R --finish TAG", fixed = TRUE)
  }
  expect_length(gh$calls(), 0L)
})

test_that("the script exits 1 and prints the recovery command when it stops", {
  gh <- local_fake_gh(list("incoming-counts.db.part" = "only copy"))
  r <- run_publish_script(local_out(), "current", PUB_DB, PUB_MAN)
  expect_identical(r$status, 1L)
  expect_match(r$output, sprintf("gh api -X PATCH %s -f name=%s", asset_api(501), PUB_DB),
               fixed = TRUE)
  expect_identical(run_publish_script(local_out(), "current", PUB_DB, repo = "")$status, 1L)
})

# ---- the step of update.yml that does so before the release is read ----

FINISH_STEP <- "Finish what an earlier run left undone"

test_that("the workflow finishes an earlier run's publish before it reads the release", {
  wf <- readLines(test_path("..", "..", ".github", "workflows", "update.yml"))
  wf[grepl("^ *#", wf)] <- ""
  at <- which(wf == paste("      - name:", FINISH_STEP))
  expect_length(at, 1L)
  steps <- grep("^      - |^  \\S", wf)
  step <- seq(at, min(steps[steps > at]) - 1L)
  uses <- grep("gh release (view|download)|scripts/(update|publish)[.]R", wf)
  expect_gt(min(setdiff(uses, step)), at)
  # It has the token and the repository from its own env or from the job's.
  job  <- max(grep("^  \\S", wf[seq_len(at)]))
  head <- seq(job, max(which(wf[seq_len(at)] == "    steps:")))
  env  <- trimws(wf[c(head, step)])
  expect_true("GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}" %in% env)
  expect_true("GH_REPO: ${{ github.repository }}" %in% env)
  expect_false(any(grepl("continue-on-error|[|][|]", wf[step])))
})

test_that("that step puts the file in place, and fails the job when it cannot", {
  withr::local_envvar(PUBLIC_TAG = "current")  # cran-coverage names its release that way
  gh <- local_fake_gh(LEFT_RELEASE)
  r <- run_step(FINISH_STEP, local_checkout())
  expect_identical(r$status, 0L)
  expect_identical(gh$calls()[1], id_call())
  expect_setequal(gh$names(), c(PUB_DB, PUB_MAN))

  # The script waits between its tries, so the step runs here with one that does not.
  gh <- local_fake_gh(LEFT_RELEASE, fail = "PATCH")
  root <- local_checkout()
  script <- file.path(root, "scripts", "publish.R")
  writeLines(gsub("Sys.sleep(20 * n)", "NULL", readLines(script), fixed = TRUE), script)
  r <- run_step(FINISH_STEP, root)
  expect_gt(r$status, 0L)
  expect_match(r$log, sprintf("gh api -X PATCH %s -f name=%s", asset_api(502), PUB_DB),
               fixed = TRUE, all = FALSE)
})
