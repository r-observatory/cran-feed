# package_version_history: what keeps it whole.
#
# The table stood still from 2026-03-10 to 2026-08-15, because its only writer
# walked CRAN's archive package by package and skipped every package it had
# seen before. Since then each update has recorded the current releases, and
# now each one also reads CRAN's index of its whole archive, so a release that
# came and went while no update ran is found by the next one.

test_that("parse_size_kb reads the units CRAN's listing actually uses", {
  expect_equal(parse_size_kb("204K"), 204)
  expect_equal(parse_size_kb("6.1M"), 6.1 * 1024)
  expect_equal(parse_size_kb("1.5M"), 1536)
  # A bare number is bytes.
  expect_equal(parse_size_kb("2048"), 2)
  expect_equal(parse_size_kb("  901K  "), 901)
})

# One row of the real Apache autoindex CRAN serves at /src/contrib/.
contrib_line <- function(pkg, ver, date, size) {
  sprintf(paste0('<tr><td><a href="%s_%s.tar.gz">%s_%s.tar.gz</a></td>',
                 '<td align="right">%s 09:41  </td>',
                 '<td align="right">%s</td><td>&nbsp;</td></tr>'),
          pkg, ver, pkg, ver, date, size)
}

test_that("parse_cran_listing pulls package, version, date and size off a listing", {
  html <- c(contrib_line("abc", "2.2.2", "2024-06-01", "204K"),
            contrib_line("AATtools", "0.0.3", "2025-02-01", "247K"),
            contrib_line("bigpkg", "1.0", "2026-01-01", "6.1M"))
  got <- parse_cran_listing(html)

  expect_equal(nrow(got), 3L)
  expect_equal(got$package, c("abc", "AATtools", "bigpkg"))
  expect_equal(got$version, c("2.2.2", "0.0.3", "1.0"))
  expect_equal(got$published, c("2024-06-01", "2025-02-01", "2026-01-01"))
  expect_equal(got$size_kb, c(204, 247, round(6.1 * 1024, 1)))
})

test_that("parse_cran_listing returns NULL when nothing on the page matches", {
  expect_null(parse_cran_listing(c("<html>", "<h1>Index of /src/contrib</h1>", "</html>")))
})

# A feed.db in which abc is recorded up to 2.2.1 and AATtools up to 0.0.2. Both
# have since released.
vh_db <- function() {
  tmp <- tempfile(fileext = ".db")
  con <- DBI::dbConnect(RSQLite::SQLite(), tmp)
  ensure_version_history(con)
  DBI::dbExecute(con, "
    INSERT INTO package_version_history (package, version, published, size_kb, source) VALUES
      ('abc','2.2.0','2022-05-01',176.0,'cran'),
      ('abc','2.2.1','2023-01-01',180.0,'cran'),
      ('AATtools','0.0.1','2024-11-01',201.4,'cran'),
      ('AATtools','0.0.2','2025-01-15',233.9,'cran')")
  DBI::dbDisconnect(con)
  tmp
}

test_that("refreshing current versions records a new release of a KNOWN package", {
  # The regression the freeze is made of. abc 2.2.2 and AATtools 0.0.3 are on
  # CRAN today, and both packages are already in the table.
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  current <- parse_cran_listing(c(contrib_line("abc", "2.2.2", "2024-06-01", "204K"),
                                  contrib_line("AATtools", "0.0.3", "2025-02-01", "247K")))
  n <- refresh_current_versions(con, current)

  expect_equal(n, 2L)
  got <- DBI::dbGetQuery(con, "
    SELECT version, size_kb FROM package_version_history
     WHERE package = 'abc' ORDER BY version")
  expect_equal(got$version, c("2.2.0", "2.2.1", "2.2.2"))
  expect_equal(got$size_kb[3], 204)

  aat <- DBI::dbGetQuery(con, "
    SELECT size_kb FROM package_version_history
     WHERE package = 'AATtools' AND version = '0.0.3'")
  expect_equal(aat$size_kb, 247)
})

test_that("refreshing leaves already-recorded archive releases alone", {
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  before <- DBI::dbGetQuery(con, "
    SELECT package, version, published, size_kb FROM package_version_history
     WHERE version <> '2.2.2' ORDER BY package, version")
  refresh_current_versions(con, parse_cran_listing(
    contrib_line("abc", "2.2.2", "2024-06-01", "204K")))
  after <- DBI::dbGetQuery(con, "
    SELECT package, version, published, size_kb FROM package_version_history
     WHERE version <> '2.2.2' ORDER BY package, version")

  expect_equal(after, before)
})

test_that("refreshing is idempotent and corrects a size CRAN has since changed", {
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  snap <- parse_cran_listing(contrib_line("abc", "2.2.1", "2023-01-01", "191K"))
  refresh_current_versions(con, snap)
  refresh_current_versions(con, snap)

  got <- DBI::dbGetQuery(con, "
    SELECT COUNT(*) AS n FROM package_version_history WHERE package = 'abc'")
  expect_equal(got$n, 2L)   # still 2.2.0 and 2.2.1, no duplicate row
  sz <- DBI::dbGetQuery(con, "
    SELECT size_kb FROM package_version_history WHERE package='abc' AND version='2.2.1'")
  expect_equal(sz$size_kb, 191)
})

test_that("refreshing an empty or absent snapshot is a no-op, not a wipe", {
  # A failed CRAN download must never be read as "CRAN has no packages".
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  expect_equal(refresh_current_versions(con, NULL), 0L)
  expect_equal(refresh_current_versions(con, data.frame()), 0L)
  n <- DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM package_version_history")$n
  expect_equal(n, 4L)
})

test_that("ensure_version_history is safe to call on a database that already has it", {
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  expect_silent(ensure_version_history(con))
  expect_equal(
    DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM package_version_history")$n, 4L)
})

# --- CRAN's index of its whole archive --------------------------------------

# Entries of CRAN's Meta/archive.rds, with the real sizes and times (UTC).
.archive_index <- list(
  calibFit = archive_entry(c("calibFit/Ancestry/calib_2.0.1.tar.gz",
                             "calibFit/calibFit_2.1.0.tar.gz"),
                           c(370298, 511322), c("2009-07-18 15:40:32", "2011-01-26 06:28:28")),
  cli      = archive_entry(c("cli/cli_2.0.1.tar.gz", "cli/cli_3.6.5.tar.gz"),
                           c(111914, 640240), c("2020-01-08 23:01:47", "2025-04-23 13:50:07")),
  cpp11    = archive_entry("cpp11/cpp11_0.5.2-2.tar.gz", 280850, "2026-01-06 12:36:11"),
  relax    = archive_entry("relax/Old/relax_1.00.tar.gz", 1000, "2005-06-24 15:56:12"))

test_that("archive_releases gives each release the date and size CRAN's listing has", {
  got <- archive_releases(.archive_index["cli"])
  expect_equal(got, data.frame(
    package = "cli", version = c("2.0.1", "3.6.5"),
    published = c("2020-01-09", "2025-04-23"),   # by the clock in Vienna
    size_kb = c(109.3, 625.2), stringsAsFactors = FALSE))
})

test_that("archive_releases leaves out the files CRAN keeps in subfolders", {
  got <- archive_releases(.archive_index)
  expect_equal(paste(got$package, got$version),
               c("calibFit 2.1.0", "cli 2.0.1", "cli 3.6.5", "cpp11 0.5.2-2"))
})

test_that("the archive adds the releases that are missing and changes none that are there", {
  db <- vh_db()
  on.exit(unlink(db))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  recorded <- function(where) DBI::dbGetQuery(con, paste("
    SELECT * FROM package_version_history WHERE", where, "ORDER BY package, version"))
  before <- recorded("TRUE")

  # abc 2.2.1 was replaced by 2.2.1.1 and that by 2.2.2 while no update ran.
  # 2.2.0 and 2.2.1 have another date and size here than in the table.
  releases <- archive_releases(list(
    abc  = archive_entry(paste0("abc/abc_", c("2.2.0", "2.2.1", "2.2.1.1"), ".tar.gz"),
                         c(1024, 2048, 3072), rep("2026-04-02 13:48:54", 3)),
    gone = archive_entry("gone/gone_0.1.tar.gz", 4096, "2012-05-01 10:00:00")))
  expect_equal(add_archived_releases(con, releases), 2L)

  new <- "(package = 'gone' OR version = '2.2.1.1')"
  expect_equal(recorded(paste("NOT", new)), before)
  expect_equal(recorded(new), data.frame(
    package = c("abc", "gone"), version = c("2.2.1.1", "0.1"),
    published = c("2026-04-02", "2012-05-01"), size_kb = c(3, 4), source = "cran",
    stringsAsFactors = FALSE))
  expect_equal(add_archived_releases(con, releases), 0L)
})

test_that("read_archive_index tries again after a failure, each time a little later", {
  seen <- new.env()
  read <- function() {
    seen$n <- length(seen$slept) + 1L
    switch(seen$n, stop("timed out"), warning("HTTP status was '503 Service Unavailable'"),
           .archive_index)
  }
  nap <- function(s) seen$slept <- c(seen$slept, s)
  said <- testthat::capture_messages(got <- read_archive_index(read, sleep = nap))
  expect_equal(got, .archive_index)
  expect_equal(seen$slept, c(5, 15))
  expect_match(said[1], "archive.rds: timed out. Trying again in 5s")
  expect_match(said[2], "503 Service Unavailable.*15s")
})

test_that("read_archive_index gives up after the last wait", {
  seen <- new.env()
  nap <- function(s) seen$slept <- c(seen$slept, s)
  expect_error(suppressMessages(read_archive_index(function() stop("timed out"), sleep = nap)),
               "Could not read .*archive.rds: timed out")
  expect_equal(seen$slept, c(5, 15, 45))
})

test_that("archive_releases says what is wrong with an index of another form", {
  entry <- .archive_index$cli
  expect_error(archive_releases(NULL), "it is not a list of packages")
  expect_error(archive_releases(list()), "it is not a list of packages")
  expect_error(archive_releases(list(entry)), "it is not a list of packages")
  expect_error(archive_releases(list(cli = entry, gone = NULL)),
               "its entry for gone is not a table of files with size and mtime")
  expect_error(archive_releases(list(cli = entry["size"])),
               "its entry for cli is not a table of files with size and mtime")
  expect_error(archive_releases(.archive_index["relax"]),
               "none of its 1 files is named <package>/<package>_<version>.tar.gz")
})

# A feed.db whose history has `older` archived releases and one current one.
.filled_db <- function(older) {
  con <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  add_archived_releases(con, data.frame(package = "old", version = seq_len(older),
                                        published = "2020-01-01", size_kb = 1))
  refresh_current_versions(con, parse_cran_listing(contrib_line("abc", "2.2.2", "2024-06-01", "204K")))
  con
}

.index_of <- function(n) {
  list(old = archive_entry(sprintf("old/old_%d.tar.gz", seq_len(n)),
                           rep(1024, n), rep("2020-01-01", n)))
}

test_that("an index with clearly fewer releases than the table has counts as not read", {
  con <- .filled_db(100)
  on.exit(DBI::dbDisconnect(con))
  read <- function(n) read_archived_releases(con, n_current = 1, read = function() .index_of(n))
  said <- capture.output(got <- read(94))
  expect_null(got)
  expect_match(said, "^::warning::.*it lists 94 releases, the table has 100 older ones")
  expect_equal(nrow(read(95)), 95L)
})

test_that("an index that cannot be used is an error only before the first fill", {
  broken <- function() stop("timed out")
  con <- .filled_db(1)
  on.exit(DBI::dbDisconnect(con))
  said <- capture.output(got <- read_archived_releases(con, 1, read = broken))
  expect_null(got)
  expect_match(said, "^::warning::.*timed out")

  # The last release before the first fill still has the walk's working list.
  DBI::dbExecute(con, "CREATE TABLE version_history_backfill (package TEXT PRIMARY KEY)")
  expect_error(read_archived_releases(con, 1, read = broken), "timed out")

  fresh <- DBI::dbConnect(RSQLite::SQLite(), ":memory:")
  on.exit(DBI::dbDisconnect(fresh), add = TRUE)
  expect_error(read_archived_releases(fresh, 1, read = broken), "timed out")
  ensure_version_history(fresh)
  expect_error(read_archived_releases(fresh, 1, read = broken), "timed out")
})

# --- the whole update -------------------------------------------------------

test_that("an update fills in old releases without an event for any of them", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir)$status, 0L)
  events <- .db_query(dir, "SELECT * FROM package_versions ORDER BY id")
  # The tables of the walk this replaced, as the last release still has them.
  .db_execute(dir, "CREATE TABLE version_history_backfill (package TEXT PRIMARY KEY, crawled_at TEXT)",
              "CREATE TABLE version_history_backfill_state (key TEXT PRIMARY KEY, value TEXT)")

  index <- file.path(dir, "archive.rds")
  saveRDS(.archive_index, index)
  r <- .run_update(dir, archive = index)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))

  # cli is on CRAN and has events, calibFit and cpp11 are not in this CRAN.
  history <- .db_query(dir, "SELECT package, version FROM package_version_history ORDER BY 1, 2")
  expect_equal(paste(history$package, history$version),
               c("calibFit 2.1.0", "cli 2.0.1", "cli 3.6.5", "cli 3.6.6", "cpp11 0.5.2-2",
                 "gone 0.1"))
  expect_equal(.db_query(dir, "SELECT * FROM package_versions ORDER BY id"), events)
  notes <- readLines(file.path(dir, "release_notes.md"))
  expect_true(all(c("| New packages | 0 |", "| Updated packages | 0 |",
                    "| Removed packages | 0 |", "| Listed with earlier releases | 0 |") %in% notes))
  tables <- .db_query(dir, "SELECT name FROM sqlite_master WHERE type = 'table'")$name
  expect_false(any(grepl("backfill", tables)))
})

test_that("the manifest says complete only when both of CRAN's lists were read", {
  dir <- withr::local_tempdir()
  complete <- function() jsonlite::fromJSON(file.path(dir, "manifest.json"))$complete
  expect_equal(.run_update(dir)$status, 0L)
  expect_true(complete())
  expect_equal(.run_update(dir, down = "src/contrib/$")$status, 0L)
  expect_false(complete())
  expect_equal(.run_update(dir, down = "archive.rds$")$status, 0L)
  expect_false(complete())
})

test_that("an update without the archive index still records events and current releases", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir)$status, 0L)
  .db_execute(dir, "UPDATE packages SET version = '3.6.5' WHERE name = 'cli'",
              "DELETE FROM package_version_history WHERE package = 'cli'")
  file.remove(file.path(dir, "manifest.json"))
  r <- .run_update(dir, down = "archive.rds$")
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_match(r$out, "^::warning::.*archive.rds", all = FALSE)
  expect_equal(.db_query(dir, "SELECT version, previous_version FROM package_versions
                               WHERE event_type = 'updated'"),
               data.frame(version = "3.6.6", previous_version = "3.6.5"))
  expect_equal(.db_query(dir, "SELECT version FROM package_version_history
                               WHERE package = 'cli'")$version, "3.6.6")
})

test_that("before the first fill, an index that cannot be read stops the update", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir)$status, 0L)
  .db_execute(dir, "CREATE TABLE version_history_backfill (package TEXT PRIMARY KEY, crawled_at TEXT)")
  before <- .db_query(dir, "SELECT * FROM packages")
  r <- .run_update(dir, down = "archive.rds$")
  expect_equal(r$status, 1L)
  expect_match(r$out, "^ERROR: .*archive.rds", all = FALSE)
  expect_equal(.db_query(dir, "SELECT * FROM packages"), before)
})

# cli as a package that left CRAN before events were recorded and is back.
.cli_returns <- function(dir) {
  .db_execute(dir, "DELETE FROM packages WHERE name = 'cli'",
              "DELETE FROM package_versions WHERE package = 'cli'")
}

.cli_events <- function(dir) .db_query(dir, "
  SELECT version, event_type, previous_version, detected_at, published
    FROM package_versions WHERE package = 'cli' ORDER BY detected_at")

test_that("the archive is added before the events, so a returning package has its first release", {
  dir <- withr::local_tempdir()
  expect_equal(.run_update(dir)$status, 0L)
  .cli_returns(dir)
  index <- file.path(dir, "archive.rds")
  saveRDS(.archive_index, index)
  expect_equal(.run_update(dir, archive = index)$status, 0L)
  expect_equal(.cli_events(dir)[1:3], data.frame(
    version = c("2.0.1", "3.6.5", "3.6.6"), event_type = c("new", "updated", "updated"),
    previous_version = c(NA, "2.0.1", "3.6.5")))
})

test_that("a returning package gets the same events in an update without the index", {
  dir <- withr::local_tempdir()
  index <- file.path(dir, "archive.rds")
  saveRDS(.archive_index, index)
  expect_equal(.run_update(dir, archive = index)$status, 0L)
  .cli_returns(dir)
  other <- withr::local_tempdir()
  file.copy(file.path(dir, "feed.db"), other)

  expect_equal(.run_update(dir, archive = index)$status, 0L)
  expect_equal(.run_update(other, down = "archive.rds$")$status, 0L)
  expect_equal(nrow(.cli_events(dir)), 3L)
  expect_equal(.cli_events(other), .cli_events(dir))

  # The next update that reads the index changes no event.
  expect_equal(.run_update(other, archive = index)$status, 0L)
  expect_equal(.cli_events(other), .cli_events(dir))
})
