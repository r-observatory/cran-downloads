# A stand-in for GitHub's side of scripts/publish.R: a fake gh on PATH that keeps
# a release in a directory and logs every call, and a way to run one step of a
# workflow against it. The same file in every stream that has scripts/publish.R.

PUB_REPO <- "o/r"

# The daily job sets this. What these tests need of the runner (its shell, its R)
# can change with a new image, and that must not cost the day. test.yml runs them.
skip_publish_tests <- function() {
  testthat::skip_if(nzchar(Sys.getenv("SKIP_PUBLISH_TESTS")), "SKIP_PUBLISH_TESTS is set")
}

# The name publish.R gives an upload of `text` until it is in place.
temp_name <- function(name, text) {
  path <- tempfile()
  on.exit(unlink(path))
  writeBin(charToRaw(text), path)
  sprintf("incoming-%s.%s.part", name, substr(file_sha256(path), 1, 16))
}
# Such an upload as an earlier run left it, for local_fake_gh().
leftover <- function(name, text) stats::setNames(list(text), temp_name(name, text))

# The fake release: assets/<id> holds an asset's bytes and names/<id> its name.
# An operation listed in `fail` exits 1: "release", "list", "upload", "DELETE",
# "PATCH". With "-once" ("release-once", ...) it fails the first time only.
# "release-502" answers with that status, and "release-404-once" says at first
# that there is no release. "upload-<file>" fails the upload of that one file,
# "DELETE-<id>" the delete of that one asset. "upload-short" stores other bytes
# and exits 0, "upload-half" leaves an unfinished asset and exits 1,
# "upload-lost" stores the file and exits 1, "DELETE-lost" deletes and exits 1,
# "PATCH-noop" exits 0 without renaming, "PATCH-lost" renames and exits 1. With
# "late" the first listing after each upload and rename is the one from before
# it. "digest-late" leaves the sha256 out of the first five listings, "digest-none"
# out of all.
FAKE_GH <- c(
  "#!/bin/sh",
  "d=\"$FAKE_GH_DIR\"",
  "printf '%s\\n' \"$*\" >> \"$d/calls.log\"",
  "fails() { [ -f \"$d/fail\" ] && grep -qx \"$1\" \"$d/fail\"; }",
  "once() { fails \"$1-once\" && [ ! -f \"$d/$1.failed\" ] && : > \"$d/$1.failed\"; }",
  "taken() { cat \"$d\"/names/* 2>/dev/null | grep -qx \"$1\"; }",
  "sha() {",
  "  if command -v sha256sum >/dev/null 2>&1; then sha256sum \"$1\" | cut -d' ' -f1",
  "  else shasum -a 256 \"$1\" | cut -d' ' -f1; fi",
  "}",
  "listing() {",
  "  if fails digest-none; then hide=1; else hide=; fi",
  "  if fails digest-late && [ \"$(grep -c '^api --paginate' \"$d/calls.log\")\" -le 5 ]; then hide=1; fi",
  "  for f in \"$d\"/assets/*; do",
  "    [ -f \"$f\" ] || continue",
  "    id=$(basename \"$f\")",
  "    if [ -n \"$hide\" ]; then sum=; else sum=\"sha256:$(sha \"$f\")\"; fi",
  "    printf '%s\\t%s\\t%s\\t%s\\t%s\\n' \"$id\" \"$(cat \"$d/names/$id\")\" \\",
  "      \"$(wc -c < \"$f\" | tr -d ' ')\" \"$(cat \"$d/states/$id\")\" \"$sum\"",
  "  done",
  "}",
  "late() { if fails late; then listing > \"$d/stale\"; fi; }",
  "case \"$1 $2\" in",
  "  'release view')",
  "    if [ -f \"$d/no-release\" ]; then echo 'release not found' >&2; exit 1; fi",
  "    cat \"$d\"/names/* 2>/dev/null; exit 0 ;;",
  "  'release create') rm \"$d/no-release\"; exit $? ;;",
  "  'release edit') exit 0 ;;",
  "  'release download')",
  "    while [ $# -gt 0 ]; do",
  "      case \"$1\" in --pattern) want=\"$2\" ;; --dir) to=\"$2\" ;; esac",
  "      shift",
  "    done",
  "    for f in \"$d\"/names/*; do",
  "      [ \"$(cat \"$f\")\" = \"$want\" ] || continue",
  "      mkdir -p \"$to\"; cp \"$d/assets/$(basename \"$f\")\" \"$to/$want\"; exit 0",
  "    done",
  "    echo 'no assets match the file pattern' >&2; exit 1 ;;",
  "  'api -i')",
  "    if fails release || once release; then exit 1; fi",
  "    if fails release-502; then printf 'HTTP/2.0 502 Bad Gateway\\r\\n\\r\\n'; exit 1; fi",
  "    if [ -f \"$d/no-release\" ] || once release-404; then printf 'HTTP/2.0 404 Not Found\\r\\n\\r\\n'; exit 1; fi",
  "    printf 'HTTP/2.0 200 OK\\r\\nServer: github.com\\r\\n\\r\\n77\\n'; exit 0 ;;",
  "  'api --paginate')",
  "    if fails list || once list; then exit 1; fi",
  "    if [ -f \"$d/stale\" ]; then cat \"$d/stale\"; rm \"$d/stale\"; else listing; fi",
  "    exit 0 ;;",
  "  'release upload')",
  "    [ \"$5 $6\" = \"--repo $FAKE_GH_REPO\" ] || exit 1",
  "    name=$(basename \"$4\")",
  "    file=$(echo \"$name\" | sed 's/^incoming-//; s/[.][0-9a-f]*[.]part$//')",
  "    ls \"$(dirname \"$4\")\" >> \"$d/staged.log\"",
  "    if fails upload || fails \"upload-$file\"; then exit 1; fi",
  "    if taken \"$name\"; then exit 1; fi",
  "    late",
  "    id=$(cat \"$d/next_id\"); echo $((id + 1)) > \"$d/next_id\"",
  "    if fails upload-short || fails upload-half; then echo cut > \"$d/assets/$id\"; else cp \"$4\" \"$d/assets/$id\"; fi",
  "    printf '%s\\n' \"$name\" > \"$d/names/$id\"; echo uploaded > \"$d/states/$id\"",
  "    if fails upload-half; then echo starter > \"$d/states/$id\"; exit 1; fi",
  "    if fails upload-lost; then exit 1; fi",
  "    exit 0 ;;",
  "  'api -X')",
  "    id=$(basename \"$4\")",
  "    if [ ! -f \"$d/assets/$id\" ]; then echo 'gh: Not Found (HTTP 404)' >&2; exit 1; fi",
  "    if [ \"$3\" = DELETE ]; then",
  "      if fails DELETE || once DELETE || fails \"DELETE-$id\"; then exit 1; fi",
  "      rm \"$d/assets/$id\" \"$d/names/$id\" \"$d/states/$id\"",
  "      if fails DELETE-lost; then exit 1; fi",
  "      exit 0",
  "    fi",
  "    if [ \"$3\" = PATCH ]; then",
  "      if fails PATCH || once PATCH; then exit 1; fi",
  "      if fails PATCH-noop; then exit 0; fi",
  "      new=${6#name=}",
  "      if taken \"$new\"; then exit 1; fi",
  "      late",
  "      printf '%s\\n' \"$new\" > \"$d/names/$id\"",
  "      if fails PATCH-lost; then exit 1; fi",
  "      exit 0",
  "    fi ;;",
  "esac",
  "echo \"fake gh: unexpected call: $*\" >&2",
  "exit 2")

# Puts the fake gh on PATH over a release holding `assets` (name = text, or the
# path of a file to copy), ids from 501 in the order given. `states` overrides an
# asset's "uploaded". With release = FALSE there is no release yet. git is a
# stand-in too, which only logs: a step's first run would push a tag.
local_fake_gh <- function(assets = list(), fail = character(0), states = list(),
                          release = TRUE, env = parent.frame()) {
  skip_publish_tests()
  dir <- withr::local_tempdir(.local_envir = env)
  bin <- file.path(dir, "bin")
  for (sub in c("bin", "assets", "names", "states")) dir.create(file.path(dir, sub))
  writeLines(FAKE_GH, file.path(bin, "gh"))
  writeLines(c("#!/bin/sh", "printf 'git %s\\n' \"$*\" >> \"$FAKE_GH_DIR/calls.log\""),
             file.path(bin, "git"))
  Sys.chmod(file.path(bin, c("gh", "git")), "0755")
  id <- 500L
  for (n in names(assets)) {
    id <- id + 1L
    to <- file.path(dir, "assets", id)
    if (file.exists(assets[[n]])) file.copy(assets[[n]], to) else writeBin(charToRaw(assets[[n]]), to)
    writeLines(n, file.path(dir, "names", id))
    writeLines(if (is.null(states[[n]])) "uploaded" else states[[n]], file.path(dir, "states", id))
  }
  writeLines(as.character(id + 1L), file.path(dir, "next_id"))
  if (!release) file.create(file.path(dir, "no-release"))
  file.create(file.path(dir, c("calls.log", "staged.log")))
  set_fail <- function(ops) writeLines(ops, file.path(dir, "fail"))
  set_fail(fail)
  withr::local_envvar(FAKE_GH_DIR = dir, FAKE_GH_REPO = PUB_REPO, .local_envir = env)
  withr::local_path(bin, action = "prefix", .local_envir = env)
  ids <- function() list.files(file.path(dir, "assets"))
  name_of <- function(i) vapply(i, function(x) readLines(file.path(dir, "names", x)), "")
  path_of <- function(name) { i <- ids(); file.path(dir, "assets", i[name_of(i) == name]) }
  list(
    fail = set_fail,
    calls = function() readLines(file.path(dir, "calls.log")),
    staged = function() readLines(file.path(dir, "staged.log")),
    names = function() unname(name_of(ids())),
    id = function(name) { i <- ids(); i[name_of(i) == name] },
    path = path_of,
    text = function(name) rawToChar(readBin(path_of(name), "raw", file.size(path_of(name)))))
}

# The names of the files uploaded, in order, as they are called on the release.
uploads <- function(calls) {
  sub("^release upload \\S+ \\S*/incoming-(\\S+)[.][0-9a-f]+[.]part .*$", "\\1",
      grep("^release upload ", calls, value = TRUE))
}

# The shell of the workflow step called `name`, read as text.
workflow_script <- function(name, file = "update.yml") {
  wf <- readLines(testthat::test_path("..", "..", ".github", "workflows", file))
  at <- which(wf == paste("      - name:", name))
  stopifnot(length(at) == 1L)
  run <- at + grep("^        run: ", wf[-seq_len(at)])[1]
  if (wf[run] != "        run: |") return(sub("^        run: ", "", wf[run]))
  body <- wf[-seq_len(run)]
  end <- which(nzchar(body) & !startsWith(body, strrep(" ", 10)))[1]
  sub("^ {10}", "", if (is.na(end)) body else body[seq_len(end - 1L)])
}

# A folder as the workflow's step finds it: the repository's scripts and an out/
# holding `files` (name = text).
local_checkout <- function(files = list(), env = parent.frame()) {
  root <- normalizePath(withr::local_tempdir(.local_envir = env))
  dir.create(file.path(root, "out"))
  file.copy(testthat::test_path("..", "..", "scripts"), root, recursive = TRUE)
  for (n in names(files)) writeBin(charToRaw(files[[n]]), file.path(root, "out", n))
  root
}

# Runs that step in `root` as GitHub does, against the fake gh on PATH.
run_step <- function(name, root, file = "update.yml") {
  writeLines(workflow_script(name, file), file.path(root, "step.sh"))
  withr::local_dir(root)
  withr::local_path(R.home("bin"), action = "suffix")
  withr::local_envvar(GH_REPO = PUB_REPO, GITHUB_STEP_SUMMARY = "", PUBLISH_PAUSE = "0")
  log <- suppressWarnings(system2("bash", c("--noprofile", "--norc", "-e", "-o", "pipefail", "step.sh"),
                                  stdout = TRUE, stderr = TRUE))
  status <- attr(log, "status")
  list(status = if (is.null(status)) 0L else as.integer(status), log = as.character(log))
}
