#!/usr/bin/env Rscript
# scripts/publish.R: puts this run's files on a release without ever taking the old ones off first.
# Run: GH_REPO=owner/repo Rscript scripts/publish.R OUT_DIR TAG FILE...
# The files go up in the order given: the manifest last, so it is never there before its files.
# And before anything is read from the release: GH_REPO=owner/repo Rscript scripts/publish.R --finish TAG
#
# `gh release upload --clobber` deletes each old asset and then uploads its replacement. When the
# upload fails, the release has neither, and the next run cannot read what it starts from:
# cran-subjects lost its database that way on 2026-11-25. Here a file goes up under a temporary name
# and is compared with the local one, and only then is the old asset deleted and the upload renamed.
# A run that stops between those two leaves the file under its temporary name. --finish renames it at
# the start of the next run, so that nobody has to.
#
# gh can report a failure for a call that took effect. So calls are made again, and what the release
# then lists decides.
#
# The same file in every stream that has it. file_sha256() is the stream's own.

PUBLISH_ASSET_JQ <- ".[] | [.id, .name, .size, .state, .digest] | @tsv"

# No download of these releases (by exact name, or *.db) matches this name. It holds the start of the
# file's sha256, so that a later run can tell whether what it finds there is the file.
publish_temp_name <- function(name, sha256) sprintf("incoming-%s.%s.part", name, substr(sha256, 1L, 16L))

#' Run gh with each argument passed intact.
#' @return list(status = exit status, out = stdout lines).
gh_cli <- function(args) {
  out <- suppressWarnings(system2("gh", shQuote(args), stdout = TRUE))
  status <- attr(out, "status")
  list(status = if (is.null(status)) 0L else as.integer(status),
       out = as.character(out))
}

# 20 seconds before the second attempt, 40 before the third, and so on. The tests of the workflow's
# steps set PUBLISH_PAUSE to 0.
wait_before <- function(n) Sys.sleep(n * as.numeric(Sys.getenv("PUBLISH_PAUSE", "20")))

asset_path <- function(repo, id) sprintf("repos/%s/releases/assets/%s", repo, id)
delete_cmd <- function(repo, id) sprintf("gh api -X DELETE %s", asset_path(repo, id))
rename_cmd <- function(repo, id, name) {
  sprintf("gh api -X PATCH %s -f name=%s", asset_path(repo, id), name)
}

#' The id of the release. gh exits 1 both when there is no such release and when
#' the request failed, so the HTTP status decides. `made` says that the workflow
#' has just made or seen the release: then a 404 is only early, and asked again.
#' @return the id, or NULL when the release does not exist.
release_id <- function(gh, repo, tag, attempts, pause, made = FALSE) {
  for (i in seq_len(attempts)) {
    if (i > 1L) pause(i - 1L)
    r <- gh(c("api", "-i", sprintf("repos/%s/releases/tags/%s", repo, tag), "--jq", ".id"))
    code <- sub("^HTTP/[0-9.]+ ([0-9]{3}).*$", "\\1", r$out[1L])
    id <- trimws(r$out[length(r$out)])
    if (identical(code, "404") && !made) return(NULL)
    if (identical(r$status, 0L) && identical(code, "200") && grepl("^[0-9]+$", id)) return(id)
  }
  if (identical(code, "404")) return(NULL)
  stop(sprintf("could not read the id of release '%s'", tag))
}

#' Every asset on the release, half made ones included (the assets API lists
#' those; gh release view does not).
#' @return data.frame(id, name, size, state, digest).
list_release_assets <- function(gh, repo, rid) {
  r <- gh(c("api", "--paginate",
            sprintf("repos/%s/releases/%s/assets?per_page=100", repo, rid),
            "--jq", PUBLISH_ASSET_JQ))
  if (!identical(r$status, 0L)) stop("could not list the release assets")
  f <- strsplit(r$out[nzchar(r$out)], "\t", fixed = TRUE)
  if (any(lengths(f) < 4L)) stop("unexpected line in the release asset listing")
  # strsplit drops a trailing empty field (an asset with no digest).
  field <- function(i) vapply(f, function(x) if (length(x) >= i) x[[i]] else "", "")
  data.frame(id = field(1), name = field(2), size = as.numeric(field(3)),
             state = field(4), digest = field(5), stringsAsFactors = FALSE)
}

# Lists the release until ok(assets) holds, or gives up.
# Returns ok and the last listing there was, NULL when every one failed.
await_assets <- function(gh, repo, rid, ok, attempts, pause) {
  last <- NULL
  for (i in seq_len(attempts)) {
    if (i > 1L) pause(i - 1L)
    a <- tryCatch(list_release_assets(gh, repo, rid), error = function(e) NULL)
    if (is.null(a)) next
    last <- a
    if (isTRUE(ok(a))) return(list(ok = TRUE, assets = a))
  }
  list(ok = FALSE, assets = last)
}

#' Delete one asset. The listing decides: a delete can take effect and still
#' report a failure, and an asset that is gone already answers 404.
#' @return TRUE when the release no longer has it.
delete_asset <- function(gh, repo, rid, id, attempts, pause) {
  for (i in seq_len(attempts)) {
    if (i > 1L) pause(i - 1L)
    if (identical(gh(c("api", "-X", "DELETE", asset_path(repo, id)))$status, 0L)) return(TRUE)
    if (await_assets(gh, repo, rid, function(a) !any(a$id == id), 1L, pause)$ok) return(TRUE)
  }
  FALSE
}

#' Rename one asset.
#' @return list(ok = shown(assets) holds, said = a rename reported success).
rename_asset <- function(gh, repo, rid, id, name, shown, attempts, pause) {
  said <- FALSE
  for (i in seq_len(attempts)) {
    if (i > 1L) pause(i - 1L)
    said <- identical(gh(c("api", "-X", "PATCH", asset_path(repo, id), "-f",
                           paste0("name=", name)))$status, 0L)
    if (said) break
  }
  list(ok = await_assets(gh, repo, rid, shown, attempts, pause)$ok, said = said)
}

# An asset is a file only when all of it has arrived.
is_whole <- function(a) a$state == "uploaded" & a$size > 0

#' What earlier runs left under a temporary name: every such name, as a run
#' after New Year no longer publishes the old year. `final` is the name each was
#' to get, and `fits` says that its sha256 is the one in its name. `why` says why
#' it is of no use. Where that is empty it may hold the only copy of what the
#' next run builds on. (The first version of this script, in cran-subjects, had
#' no sha256 in the name.)
leftover_uploads <- function(assets) {
  form <- "^incoming-(.+?)(?:[.]([0-9a-f]{16}))?[.]part$"
  left <- assets[grepl(form, assets$name, perl = TRUE), , drop = FALSE]
  left$final <- sub(form, "\\1", left$name, perl = TRUE)
  sha <- sub(form, "\\2", left$name, perl = TRUE)
  known <- nzchar(sha) & nzchar(left$digest)
  left$fits <- known & startsWith(left$digest, paste0("sha256:", sha))
  left$why <- ifelse(!is_whole(left), "an unfinished upload",
              ifelse(known & !left$fits, "its sha256 is not the one in its name",
              ifelse(left$final %in% assets$name[is_whole(assets)], paste(left$final, "is in place"), "")))
  left
}

# How a person puts such a file in place. An unfinished asset can stand under the final name.
place_cmds <- function(repo, assets, id, final) {
  paste(c(delete_cmd(repo, assets$id[assets$name == final]), rename_cmd(repo, id, final)),
        collapse = "\n  ")
}

#' Before any write: removes what earlier runs left, and stops at a file that is
#' only there under its temporary name. --finish puts those in place when a run
#' starts, so this is the second net.
clear_leftover_uploads <- function(gh, repo, rid, assets, attempts, pause) {
  left <- leftover_uploads(assets)
  only <- left[!nzchar(left$why), , drop = FALSE]
  if (nrow(only) > 0L) {
    stop(paste(sprintf(paste0("%s (asset %s) is on the release and %s is not: an earlier run stopped ",
                              "before renaming its upload. Nothing was changed. Put it in place with:\n  %s"),
                       only$name, only$id, only$final,
                       mapply(function(id, final) place_cmds(repo, assets, id, final), only$id, only$final)),
               collapse = "\n"))
  }
  for (i in seq_len(nrow(left))) {
    message(sprintf("removing %s (asset %s) left by an earlier run: %s", left$name[i], left$id[i], left$why[i]))
    if (!delete_asset(gh, repo, rid, left$id[i], attempts, pause)) {
      stop(sprintf("could not remove %s (asset %s) left by an earlier run. Delete it with:\n  %s",
                   left$name[i], left$id[i], delete_cmd(repo, left$id[i])))
    }
  }
  invisible(TRUE)
}

#' How a listing shows the file called `name`: "fits" or "differs" from the local
#' one, "no digest" while GitHub has its size right and gives no sha256 yet, or
#' "absent" while it is not there or not whole.
upload_state <- function(assets, name, size, digest) {
  r <- assets[assets$name == name, , drop = FALSE]
  if (nrow(r) != 1L || !identical(r$state, "uploaded")) return("absent")
  if (!isTRUE(r$size == size)) return("differs")
  if (!nzchar(r$digest)) return("no digest")
  if (identical(r$digest, digest)) "fits" else "differs"
}

# GitHub works out the size and sha256 of what it was sent, and does not say how long that takes. So
# the wait grows with the file: 2 minutes for a small one, and 9 for one of 740 MB or more.
digest_checks <- function(size, attempts) attempts + min(ceiling(size / 150e6), 5)

#' Waits until the release shows the upload called `temp`, and then for its
#' sha256. An upload that gh reports as failed (`said` is FALSE) can be there all
#' the same, but is not waited for that long.
#' @return list(state = as in upload_state(), assets = the last listing).
await_upload <- function(gh, repo, rid, temp, size, digest, said, attempts, pause) {
  state <- function(a) if (is.null(a)) "absent" else upload_state(a, temp, size, digest)
  got <- await_assets(gh, repo, rid, function(a) state(a) != "absent",
                      if (said) digest_checks(size, attempts) else attempts, pause)$assets
  if (state(got) == "no digest") {
    message("waiting for the sha256 of ", temp)
    later <- await_assets(gh, repo, rid, function(a) state(a) %in% c("fits", "differs"),
                          digest_checks(size, attempts), pause)$assets
    if (!is.null(later)) got <- later
  }
  list(state = state(got), assets = got)
}

#' Replace one asset: upload file (already named with the temporary name), check
#' its size and sha256, delete the old asset by id, rename the upload, check again.
swap_asset <- function(gh, repo, rid, tag, file, final, sha256, attempts = 3L,
                       pause = wait_before) {
  temp <- basename(file)
  size <- file.size(file)
  digest <- paste0("sha256:", sha256)

  message(sprintf("uploading %s as %s (%s bytes, %s)", final, temp,
                  format(size, scientific = FALSE), digest))
  said <- identical(gh(c("release", "upload", tag, file, "--repo", repo))$status, 0L)
  seen <- await_upload(gh, repo, rid, temp, size, digest, said, attempts, pause)
  if (!(seen$state %in% c("fits", "no digest"))) {
    # What is there is not the file. The next publish would remove it as well.
    bad  <- seen$assets$id[seen$assets$name == temp]
    kept <- bad[!vapply(bad, function(id) delete_asset(gh, repo, rid, id, attempts, pause), NA)]
    stop(sprintf("%s; %s was not touched.%s",
                 if (seen$state == "differs") paste("the release shows a", temp, "that is not the local file")
                 else if (said) paste("the release does not show", temp)
                 else paste("uploading", temp, "failed"),
                 final,
                 if (length(kept)) paste0(" Delete the upload with:\n  ", delete_cmd(repo, kept[1L])) else ""))
  }
  # A missing sha256 is not a difference. Every byte has arrived by then, and a run that stopped here
  # would stop every day.
  if (seen$state == "no digest") message("GitHub shows no sha256 for ", temp, " yet; its size is right")
  up  <- seen$assets[seen$assets$name == temp, , drop = FALSE]
  old <- seen$assets[seen$assets$name == final, , drop = FALSE]

  if (nrow(old) == 1L) {
    message(sprintf("replacing %s (asset %s) with asset %s; should this stop before the rename, recover with: %s",
                    final, old$id, up$id, rename_cmd(repo, up$id, final)))
    if (!delete_asset(gh, repo, rid, old$id, attempts, pause)) {
      stop(sprintf(paste0("deleting %s (asset %s) failed. This run's file stays on the release as %s ",
                          "(asset %s). If asset %s is still listed, delete it with\n  %s\n",
                          "then finish the swap with\n  %s"),
                   final, old$id, temp, up$id, old$id, delete_cmd(repo, old$id),
                   rename_cmd(repo, up$id, final)))
    }
  }
  done <- rename_asset(gh, repo, rid, up$id, final, function(a) {
    upload_state(a, final, size, digest) %in% c("fits", "no digest") &&
      any(a$name == final & a$id == up$id) && !any(a$name == temp) && !any(a$id %in% old$id)
  }, attempts, pause)
  if (!done$ok && !done$said) {
    stop(sprintf(paste0("renaming %s (asset %s) to %s failed%s. %s is left on the release and ",
                        "holds the full file. The next run puts it in place; to do it now:\n  %s"),
                 temp, up$id, final,
                 if (nrow(old) == 1L) sprintf(" after the old %s (asset %s) was deleted", final, old$id) else "",
                 temp, rename_cmd(repo, up$id, final)))
  }
  if (!done$ok) {
    stop(sprintf(paste0("after the rename the release does not show %s as asset %s (%s bytes, %s). ",
                        "Asset %s holds the full file; if it is still named %s, the next run puts it ",
                        "in place; to do it now:\n  %s"),
                 final, up$id, format(size, scientific = FALSE), digest, up$id, temp,
                 rename_cmd(repo, up$id, final)))
  }
  message(sprintf("%s is now asset %s (%s bytes, %s)", final, up$id,
                  format(size, scientific = FALSE), digest))
  invisible(up$id)
}

# Says in the log and in the job summary why a mode stopped, and gives its exit status.
report_stop <- function(e, title, summary_path) {
  msg <- conditionMessage(e)
  message("publish stopped: ", msg)
  if (nzchar(summary_path)) {
    cat(paste("##", title), "", "```", msg, "```", file = summary_path, sep = "\n", append = TRUE)
  }
  1L
}

#' Put one leftover upload in place: the row `left` of leftover_uploads(assets).
place_leftover <- function(gh, repo, rid, assets, left, attempts, pause) {
  cant <- function(why) {
    stop(sprintf(paste0("an earlier run left %s (asset %s) on the release and no %s, and %s. This run ",
                        "stops before it reads the release. Put it in place with:\n  %s"),
                 left$name, left$id, left$final, why, place_cmds(repo, assets, left$id, left$final)))
  }
  if (!left$fits) cant("without a sha256 to compare nobody can tell whether it is the file")
  # What stands under the final name is unfinished, or the upload would not be needed.
  for (id in assets$id[assets$name == left$final]) {
    message(sprintf("removing %s (asset %s): an unfinished upload", left$final, id))
    if (!delete_asset(gh, repo, rid, id, attempts, pause)) cant("deleting an unfinished one failed")
  }
  done <- rename_asset(gh, repo, rid, left$id, left$final, function(a) {
    any(a$id == left$id & a$name == left$final)
  }, attempts, pause)
  if (!done$ok) cant("renaming it failed")
  message(sprintf("%s (asset %s), left by an earlier run, is now %s", left$name, left$id, left$final))
}

#' Put in place what an earlier run left whole on the release without its final
#' asset, so that this run reads what that one published. What is of no use stays
#' for the next publish to remove, and the log says so. With no such release yet,
#' or nothing left, nothing happens. A run that cannot do this must not start, so
#' it asks for longer than a publish: five minutes for each request that fails.
#' @return 0 on success, 1 when a file is not in place or the release cannot be read.
finish_release <- function(repo, tag, gh = gh_cli, attempts = 6L,
                           pause = wait_before, summary_path = "") {
  tryCatch({
    if (!nzchar(repo)) stop("GH_REPO is not set")
    rid <- release_id(gh, repo, tag, attempts, pause)
    if (is.null(rid)) return(0L)
    # Once more also while an upload made just now has no sha256 yet.
    now <- await_assets(gh, repo, rid, function(a) {
      left <- leftover_uploads(a)
      !any(!nzchar(left$why) & !nzchar(left$digest))
    }, attempts, pause)$assets
    if (is.null(now)) stop("could not list the release assets")
    left <- leftover_uploads(now)
    for (i in which(nzchar(left$why))) {
      message(sprintf("%s (asset %s), left by an earlier run, stays until the next publish: %s",
                      left$name[i], left$id[i], left$why[i]))
    }
    only <- left[!nzchar(left$why), , drop = FALSE]
    # Of two runs' uploads of one file the later is the one to have.
    only <- only[order(as.numeric(only$id), decreasing = TRUE), , drop = FALSE]
    only <- only[!duplicated(only$final), , drop = FALSE]
    for (i in seq_len(nrow(only))) place_leftover(gh, repo, rid, now, only[i, ], attempts, pause)
    0L
  }, error = function(e) {
    report_stop(e, sprintf("Finishing an earlier publish to the %s release stopped", tag), summary_path)
  })
}

#' Publish out_dir's files to the release, one swap each, in the order given.
#' @return 0 on success, 1 on any failure; the message and the job summary say why.
publish_release <- function(out_dir, repo, tag, files, gh = gh_cli, attempts = 3L,
                            pause = wait_before, summary_path = "") {
  stage <- file.path(out_dir, "publish")
  on.exit(unlink(stage, recursive = TRUE), add = TRUE)
  tryCatch({
    if (!nzchar(repo)) stop("GH_REPO is not set")
    if (length(files) == 0L) stop("no file was given to publish")
    paths <- file.path(out_dir, files)
    if (!all(file.exists(paths))) {
      stop("nothing to publish, missing: ", paste(paths[!file.exists(paths)], collapse = " "))
    }
    rid <- release_id(gh, repo, tag, attempts, pause, made = TRUE)
    if (is.null(rid)) stop(sprintf("there is no release '%s'", tag))
    now <- await_assets(gh, repo, rid, function(a) TRUE, attempts, pause)$assets
    if (is.null(now)) stop("could not list the release assets")
    clear_leftover_uploads(gh, repo, rid, now, attempts, pause)
    unlink(stage, recursive = TRUE)
    dir.create(stage, recursive = TRUE)
    for (i in seq_along(files)) {
      sha256 <- file_sha256(paths[i])
      staged <- file.path(stage, publish_temp_name(files[i], sha256))
      if (!file.copy(paths[i], staged)) stop("could not stage ", paths[i])
      swap_asset(gh, repo, rid, tag, staged, files[i], sha256, attempts, pause)
      unlink(staged)  # a runner may have no room for a second copy of every file
    }
    0L
  }, error = function(e) {
    report_stop(e, sprintf("Publish to the %s release stopped", tag), summary_path)
  })
}

if (sys.nframe() == 0L) {
  args <- commandArgs(trailingOnly = TRUE)
  finish <- identical(args[1L], "--finish")
  if (!all(nzchar(args)) || (if (finish) length(args) != 2L else length(args) < 3L)) {
    message("usage: GH_REPO=owner/repo Rscript scripts/publish.R OUT_DIR TAG FILE...\n",
            "       GH_REPO=owner/repo Rscript scripts/publish.R --finish TAG")
    quit(save = "no", status = 2L)
  }
  if (finish) {
    quit(save = "no", status = finish_release(
      repo = Sys.getenv("GH_REPO"), tag = args[2L], summary_path = Sys.getenv("GITHUB_STEP_SUMMARY")))
  }
  file_arg <- sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))
  script_dir <- if (length(file_arg) == 1L) dirname(normalizePath(file_arg)) else "scripts"
  # file_sha256() is in helpers.R, or in export.R where a stream has no helpers.R.
  helpers <- file.path(script_dir, c("helpers.R", "export.R"))
  source(helpers[file.exists(helpers)][1L])
  quit(save = "no", status = publish_release(
    args[1L], repo = Sys.getenv("GH_REPO"), tag = args[2L], files = args[-(1:2)],
    summary_path = Sys.getenv("GITHUB_STEP_SUMMARY")))
}
