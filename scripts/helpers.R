# scripts/helpers.R: testable helpers for the cran-feed pipeline.
#
# Two groups:
#
#   * Release manifest (manifest.json), shipping alongside feed.db. No side
#     effects beyond writing the file the caller names; sourced by
#     scripts/update.R after the database is finalized and its connection
#     closed.
#   * package_version_history: reading CRAN's two lists of source tarballs and
#     adding them to the table. They live here rather than inside the flat
#     script so tests/testthat can reach them, which is the same reason the
#     manifest helpers do.

#' Compute the lowercase hex SHA-256 of a file's exact on-disk bytes.
#'
#' Uses whatever the runner already provides, in preference order:
#'   1. digest  package        (if installed)
#'   2. openssl package        (if installed)
#'   3. sha256sum (coreutils)  - present on the ubuntu-latest CI runner
#'   4. shasum -a 256 (BSD)    - macOS/local fallback
#' No heavy dependency is declared: on CI (which installs RSQLite, DBI,
#' jsonlite, testthat) the coreutils `sha256sum` path is used unless a sibling
#' package pulls in digest/openssl, in which case that path wins automatically.
file_sha256 <- function(path) {
  if (requireNamespace("digest", quietly = TRUE)) {
    return(tolower(digest::digest(file = path, algo = "sha256")))
  }
  if (requireNamespace("openssl", quietly = TRUE)) {
    con <- file(path, open = "rb")
    on.exit(close(con), add = TRUE)
    return(tolower(as.character(openssl::sha256(con))))
  }
  sha_tool <- Sys.which("sha256sum")
  if (nzchar(sha_tool)) {
    out <- system2(sha_tool, shQuote(path), stdout = TRUE)
    return(tolower(sub("\\s.*$", "", out[1])))
  }
  shasum_tool <- Sys.which("shasum")
  if (nzchar(shasum_tool)) {
    out <- system2(shasum_tool, c("-a", "256", shQuote(path)), stdout = TRUE)
    return(tolower(sub("\\s.*$", "", out[1])))
  }
  stop("No SHA-256 backend found (need one of: digest, openssl, sha256sum, shasum)")
}

#' Build the integrity / completeness core describing a finalized SQLite file.
#'
#' Returns a named list of TOP-LEVEL manifest fields computed from the exact
#' on-disk bytes of `db_path` (call this only after the file is finalized and
#' its DB connection closed, so no open handle or -wal/-shm sidecar skews the
#' size/hash):
#'   * db_filename - basename of the file
#'   * db_bytes    - byte size of the file as a double. Deliberately NOT cast
#'                   to integer: R's integer range is 32-bit and overflows to
#'                   NA (serialized as the string "NA") for files >= ~2 GiB.
#'                   As a double it always serializes as a JSON number.
#'   * db_sha256   - lowercase hex sha256 of the file's exact bytes
#'   * tables      - named list mapping each user table to its row count
#'   * complete    - passed through by the caller. complete = the DB holds the
#'                   full, non-partial dataset (full-not-partial), NOT freshness:
#'                   freshness is tracked separately via generated_at and the
#'                   db_sha256 fingerprint. A pipeline with a genuine
#'                   partial/bootstrap state would DERIVE this instead of
#'                   hardcoding it; the caller documents its choice.
#' Lets a downstream merge content-verify the asset it pulls and confirm the
#' expected tables/rows are present.
summary_integrity_core <- function(db_path, complete = TRUE) {
  stopifnot(file.exists(db_path))

  con <- DBI::dbConnect(RSQLite::SQLite(), db_path)
  tables <- tryCatch({
    tbl_names <- DBI::dbGetQuery(con, "
      SELECT name FROM sqlite_master
       WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
       ORDER BY name")$name

    stats::setNames(
      lapply(tbl_names, function(t) {
        DBI::dbGetQuery(con, sprintf('SELECT count(*) AS n FROM "%s"', t))$n
      }),
      tbl_names
    )
  }, finally = DBI::dbDisconnect(con))

  # db_bytes/db_sha256 read the raw on-disk file only after the connection
  # above is closed, so no open handle or journal file skews the hash/size.
  list(
    db_filename = basename(db_path),
    db_bytes    = file.size(db_path),
    db_sha256   = file_sha256(db_path),
    tables      = tables,
    complete    = complete
  )
}

#' Write the release manifest.json describing the finalized primary DB.
#'
#' Top-level fields: generated_at plus the integrity/completeness core produced
#' by summary_integrity_core(). `core` is merged as TOP-LEVEL fields (not nested)
#' so a downstream merge can read db_filename/db_bytes/db_sha256/tables/complete
#' directly. generated_at records freshness independently of `complete`.
write_manifest <- function(path, core,
                           generated_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ",
                                                 tz = "UTC")) {
  obj <- c(list(generated_at = generated_at), core)
  json <- jsonlite::toJSON(obj, auto_unbox = TRUE, pretty = TRUE, null = "null")
  writeLines(json, path)
  invisible(path)
}

# ---------------------------------------------------------------------------
# Retention: what a run may not lose relative to the release it started from
# ---------------------------------------------------------------------------

# Tables that only ever grow, each with the column that dates its rows. feed.db
# travels in the release asset, so each run's output is the next run's input,
# and neither can be rebuilt from CRAN: the event log exists only here, and the
# history has releases whose files CRAN has since removed.
# `packages` and `reverse_dependencies` are rebuilt from CRAN on every run and
# are deliberately not held to this.
ACCUMULATING_TABLES <- c(package_versions        = "detected_at",
                         package_version_history = "published")

#' How big each accumulating table is and how far back it reaches.
#'
#' Recorded in the manifest so the NEXT run can check it did not lose anything.
#' Row counts alone are not enough: a log that slid forward keeps its count
#' while losing its earliest rows.
feed_coverage <- function(db_path) {
  con <- DBI::dbConnect(RSQLite::SQLite(), db_path)
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  present <- DBI::dbListTables(con)
  out <- list()
  for (tbl in intersect(names(ACCUMULATING_TABLES), present)) {
    col <- ACCUMULATING_TABLES[[tbl]]
    r <- DBI::dbGetQuery(con, sprintf(
      'SELECT COUNT(*) AS n, MIN("%s") AS lo, MAX("%s") AS hi FROM "%s"', col, col, tbl))
    out[[tbl]] <- list(rows = as.integer(r$n), min = r$lo, max = r$hi)
  }
  out
}

#' What this run would destroy relative to the release it started from.
#'
#' cran-queue lost its history twice to a run that started from an empty file
#' and published it: on 2026-07-16 a swallowed download, on 2026-10-03 a
#' swallowed release lookup. Both runs were green, because nothing compared
#' what they published with what they had been given. This is that comparison.
#'
#' `prior` is the previous release's parsed manifest.json, or NULL for a genuine
#' cold start. Manifests published before this existed carry `tables` but no
#' `coverage`, so row counts fall back to `tables` rather than passing
#' vacuously on exactly the releases this first has to compare against.
#'
#' Returns a character vector of violations, empty when the run keeps
#' everything.
retention_violations <- function(now, prior) {
  if (is.null(prior)) return(character(0))
  usable <- function(x) !is.null(x) && length(x) == 1L && !is.na(x)
  out <- character(0)
  for (tbl in names(ACCUMULATING_TABLES)) {
    was <- prior$coverage[[tbl]]
    was_rows <- was$rows
    if (!usable(was_rows)) was_rows <- prior$tables[[tbl]]
    if (!usable(was_rows)) next
    is_now <- now[[tbl]]
    now_rows <- if (is.null(is_now)) 0L else is_now$rows
    if (now_rows < as.integer(was_rows)) {
      out <- c(out, sprintf("%s fell from %d rows to %d", tbl, as.integer(was_rows), now_rows))
    }
    if (usable(was$min) && usable(is_now$min) && is_now$min > was$min) {
      out <- c(out, sprintf("the earliest %s.%s moved forward from %s to %s",
                            tbl, ACCUMULATING_TABLES[[tbl]], was$min, is_now$min))
    }
  }
  out
}

#' Read the previous release's manifest.json, or NULL when there is none.
#'
#' A manifest that is present but unreadable stops the run: carrying on would
#' make the retention check pass vacuously, which is the hole this closes.
read_prior_manifest <- function(path) {
  if (!file.exists(path)) return(NULL)
  jsonlite::fromJSON(path, simplifyVector = FALSE)
}

#' Check a finalized feed.db against the previous release, then write its
#' manifest with the coverage the next run will be checked against. `complete`
#' goes into it as given; see update.R for what it says.
#'
#' Call only after the database connection is closed, so the hash describes the
#' exact on-disk bytes. Stops, writing nothing, when the run lost history.
publish_manifest <- function(db_path, prior, manifest_path, complete) {
  coverage <- feed_coverage(db_path)
  violations <- retention_violations(coverage, prior)
  if (length(violations) > 0) {
    cat("\nRefusing to publish: this run would drop history the last release had.\n")
    for (v in violations) cat("  -", v, "\n")
    cat("The previous release still holds it. Do not re-run until the cause is known.\n")
    stop("retention check failed")
  }
  core <- summary_integrity_core(db_path, complete = complete)
  core$coverage <- coverage
  write_manifest(manifest_path, core)
  invisible(core)
}

# ---------------------------------------------------------------------------
# The live CRAN list
# ---------------------------------------------------------------------------

#' CRAN's PACKAGES index as available.packages() reads it, with only the
#' duplicates filter. The default filters would drop OS_type: windows packages
#' and any package needing a newer R than this runner, and the next run would
#' record them as removed. A Recommended package listed twice keeps one row.
cran_available <- function(repos = "https://cloud.r-project.org") {
  utils::available.packages(repos = repos, type = "source", filters = "duplicates")
}

# ---------------------------------------------------------------------------
# package_versions events
# ---------------------------------------------------------------------------

#' Delete "new" events that have an earlier row for the same (package, version).
#' The tracker's first run and the later history seed both recorded some
#' versions; a genuine "new" is the first row for its pair. Real releases and
#' "removed" events are untouched. Returns the number of rows deleted.
collapse_duplicate_new_events <- function(con) {
  DBI::dbExecute(con, "CREATE INDEX IF NOT EXISTS idx_pv_pkg_ver ON package_versions (package, version)")
  DBI::dbExecute(con, "
    DELETE FROM package_versions
     WHERE event_type = 'new'
       AND EXISTS (
         SELECT 1 FROM package_versions p2
          WHERE p2.package = package_versions.package
            AND p2.version = package_versions.version
            AND p2.detected_at < package_versions.detected_at)")
}

#' Which of `pkgs` still have a "new" event detected at `detected_at`, that is,
#' which were really new this run once the collapse has run.
surviving_new <- function(con, pkgs, detected_at) {
  if (length(pkgs) == 0L) return(character(0))
  kept <- DBI::dbGetQuery(con, "
    SELECT DISTINCT package FROM package_versions
     WHERE event_type = 'new' AND detected_at = ?", params = list(detected_at))$package
  intersect(pkgs, kept)
}

#' Seed events for packages listed for the first time that are not new to CRAN.
#'
#' `pkgs` maps package to its current CRAN version (a named character vector).
#' A package with no package_versions row whose first release in
#' package_version_history is more than `min_age_days` before `today` was
#' hidden, not new: a listing filter kept it out. Its history becomes events,
#' first release "new" and later ones "updated", each dated to its publication
#' day. A current version the history does not have yet is added as "updated"
#' from the newest one it has. The caller must have added CRAN's archive to the
#' history before. Returns the seeded package names, which the caller must not
#' record as new.
seed_events_for_first_sighted <- function(con, pkgs, today, min_age_days = 30L) {
  pkgs <- pkgs[!is.na(names(pkgs)) & nzchar(names(pkgs))]
  if (length(pkgs) == 0L || !DBI::dbExistsTable(con, "package_version_history")) {
    return(character(0))
  }
  seen <- DBI::dbGetQuery(con, "SELECT DISTINCT package FROM package_versions")$package
  pkgs <- pkgs[!(names(pkgs) %in% seen)]
  if (length(pkgs) == 0L) return(character(0))
  day    <- format(as.Date(today), "%Y-%m-%d")
  cutoff <- format(as.Date(today) - min_age_days, "%Y-%m-%d")
  seeded <- character(0)
  DBI::dbBegin(con)
  tryCatch({
    for (p in names(pkgs)) {
      h <- DBI::dbGetQuery(con, "
        SELECT version, published FROM package_version_history
         WHERE package = ? AND published IS NOT NULL AND published != ''
         ORDER BY published ASC, version ASC", params = list(p))
      if (nrow(h) == 0L || min(h$published) >= cutoff) next
      ev <- data.frame(
        version = h$version, previous_version = c(NA_character_, utils::head(h$version, -1L)),
        detected_at = paste0(h$published, "T00:00:00Z"), published = h$published,
        stringsAsFactors = FALSE)
      current <- unname(pkgs[[p]])
      if (!is.na(current) && !(current %in% h$version)) {
        ev <- rbind(ev, data.frame(version = current, previous_version = utils::tail(h$version, 1L),
                                   detected_at = paste0(day, "T00:00:00Z"),
                                   published = NA_character_, stringsAsFactors = FALSE))
      }
      ev$event_type <- ifelse(is.na(ev$previous_version), "new", "updated")
      DBI::dbExecute(con, "
        INSERT INTO package_versions (package, version, event_type, previous_version,
                                      removal_reason, detected_at, published)
        VALUES (?, ?, ?, ?, NULL, ?, ?)",
        params = list(rep(p, nrow(ev)), ev$version, ev$event_type, ev$previous_version,
                      ev$detected_at, ev$published))
      seeded <- c(seeded, p)
    }
    DBI::dbCommit(con)
  }, error = function(e) {
    DBI::dbRollback(con)
    stop(e)
  })
  seeded
}

# ---------------------------------------------------------------------------
# package_version_history
#
# This table is the org's only record of a CRAN package's COMPRESSED tarball
# size, which is what the viewer prints as "Download size". Nothing downstream
# can reconstruct it: cran-code-metrics measures uncompressed source bytes, a
# different quantity (median ~2545x size_kb across the keys the two share, where
# a unit conversion would be a flat 1024x). So the table has to stay, and it has
# to stay current.
#
# Every update reads both of CRAN's lists of source tarballs, whole, in one
# request each:
#
#   refresh_current_versions()  /src/contrib/, the current release of every
#                               package on CRAN.
#   add_archived_releases()     Meta/archive.rds, every earlier release, and
#                               every release of a package that left CRAN.
#
# So a release that came and went while no update ran is found by the next one.
# A list that cannot be used is left to the next update, see
# read_archived_releases().
# ---------------------------------------------------------------------------

#' Parse a size as CRAN's directory index writes it ("4.7K", "901K", "6.1M")
#' into numeric kilobytes. A bare number is bytes.
parse_size_kb <- function(s) {
  s <- trimws(s)
  if (grepl("M$", s)) return(as.numeric(sub("M$", "", s)) * 1024)
  if (grepl("K$", s)) return(as.numeric(sub("K$", "", s)))
  as.numeric(s) / 1024
}

#' Parse a CRAN Apache directory listing into a data frame of
#' package / version / published / size_kb.
#'
#' For /src/contrib/, which lists every current tarball. Returns NULL when the
#' page holds no tarball rows, which is how a fetch that returned an error page
#' is told apart from one that returned nothing.
parse_cran_listing <- function(html) {
  pattern <- paste0(
    "([A-Za-z][A-Za-z0-9.]*[A-Za-z0-9])_([^\"]+)\\.tar\\.gz</a>",
    ".*?(\\d{4}-\\d{2}-\\d{2})\\s+\\d{2}:\\d{2}\\s*",
    "</td>\\s*<td[^>]*>\\s*([0-9.]+[KMG]?)")

  packages <- character(); versions <- character()
  dates    <- character(); sizes    <- numeric()

  for (line in html) {
    parts <- regmatches(line, regexec(pattern, line, perl = TRUE))[[1]]
    if (length(parts) == 0) next
    packages <- c(packages, parts[2])
    versions <- c(versions, parts[3])
    dates    <- c(dates,    parts[4])
    sizes    <- c(sizes,    parse_size_kb(parts[5]))
  }

  if (length(packages) == 0) return(NULL)

  data.frame(
    package = packages, version = versions,
    published = dates, size_kb = round(sizes, 1),
    stringsAsFactors = FALSE)
}

#' Create package_version_history and its indexes if they are not there yet.
ensure_version_history <- function(con) {
  DBI::dbExecute(con, "
    CREATE TABLE IF NOT EXISTS package_version_history (
      package   TEXT NOT NULL,
      version   TEXT NOT NULL,
      published TEXT,
      size_kb   REAL,
      source    TEXT DEFAULT 'cran',
      PRIMARY KEY (package, version))")
  DBI::dbExecute(con, "
    CREATE INDEX IF NOT EXISTS idx_pvh_package   ON package_version_history (package)")
  DBI::dbExecute(con, "
    CREATE INDEX IF NOT EXISTS idx_pvh_published ON package_version_history (published)")
  invisible(TRUE)
}

#' Fold a /src/contrib/ snapshot into package_version_history.
#'
#' Keyed on (package, version), so it inserts the releases that are new and
#' corrects the size of ones already recorded, and touches nothing else: the
#' rows of older releases are left exactly as they were.
#'
#' An empty or NULL snapshot writes nothing and returns 0. A failed download
#' must never be read as "CRAN has no packages": there is no delete here, so the
#' worst case of a bad fetch is a cycle that changes nothing.
#'
#' Returns the number of rows written.
refresh_current_versions <- function(con, current) {
  if (is.null(current) || nrow(current) == 0) return(0L)
  ensure_version_history(con)

  src <- if ("source" %in% names(current)) current$source else rep("cran", nrow(current))

  DBI::dbBegin(con)
  n <- tryCatch({
    DBI::dbExecute(con, "
      INSERT OR REPLACE INTO package_version_history
        (package, version, published, size_kb, source)
      VALUES (?, ?, ?, ?, ?)",
      params = list(current$package, current$version,
                    current$published, current$size_kb, src))
    DBI::dbCommit(con)
    nrow(current)
  }, error = function(e) {
    DBI::dbRollback(con)
    stop(e)
  })
  as.integer(n)
}

#' CRAN's index of its archive: a list with one file.info() frame per package,
#' its rows named "<package>/<package>_<version>.tar.gz".
ARCHIVE_INDEX_URL <- "https://cran.r-project.org/src/contrib/Meta/archive.rds"

#' Read that index. A read that fails is tried again after each of `waits`
#' seconds and is an error once they are used up. `read` and `sleep` are for
#' the tests.
read_archive_index <- function(read = download_archive_index,
                               waits = c(5, 15, 45), sleep = Sys.sleep) {
  for (wait in c(waits, NA)) {
    index <- tryCatch(read(), error = identity, warning = identity)
    if (!inherits(index, "condition")) return(index)
    why <- paste0("Could not read ", ARCHIVE_INDEX_URL, ": ", conditionMessage(index))
    if (is.na(wait)) stop(why, call. = FALSE)
    message(why, ". Trying again in ", wait, "s.")
    sleep(wait)
  }
}

download_archive_index <- function() {
  file <- tempfile(fileext = ".rds")
  on.exit(unlink(file))
  download.file(ARCHIVE_INDEX_URL, file, quiet = TRUE, mode = "wb")
  readRDS(file)
}

#' The releases in that index as package / version / published / size_kb.
#'
#' `published` is the file's day by the clock in Vienna, which is what CRAN's
#' listings show. A file in a subfolder is left out, such as
#' "calibFit/Ancestry/calib_2.0.1.tar.gz" or "relax/Old/relax_1.00.tar.gz".
#' An index of another form is an error that says what is wrong with it.
archive_releases <- function(index) {
  wrong <- function(...) stop("CRAN's archive index has an unexpected form: ", ..., call. = FALSE)
  if (!is.list(index) || is.null(names(index))) wrong("it is not a list of packages")
  is_files <- vapply(index, function(x) is.data.frame(x) && all(c("size", "mtime") %in% names(x)),
                     logical(1))
  if (!all(is_files)) {
    wrong("its entry for ", names(index)[!is_files][1],
          " is not a table of files with size and mtime")
  }
  column <- function(read) unlist(lapply(index, read), use.names = FALSE)
  pkg    <- rep(names(index), vapply(index, nrow, integer(1)))
  path   <- column(rownames)
  prefix <- paste0(pkg, "/", pkg, "_")
  version <- substr(path, nchar(prefix) + 1L, nchar(path) - nchar(".tar.gz"))
  mtime <- .POSIXct(column(function(files) as.numeric(files$mtime)))
  releases <- data.frame(
    package = pkg, version = version,
    published = format(mtime, "%Y-%m-%d", tz = "Europe/Vienna"),
    size_kb = round(column(function(files) files$size) / 1024, 1),
    stringsAsFactors = FALSE)
  releases <- releases[startsWith(path, prefix) & endsWith(path, ".tar.gz"), ]
  if (nrow(releases) == 0L) {
    wrong("none of its ", length(path), " files is named <package>/<package>_<version>.tar.gz")
  }
  releases
}

#' Whether CRAN's archive has been added to package_version_history before. The
#' first update that does so drops version_history_backfill, which releases up
#' to December 2026 carry.
archive_added_before <- function(con) {
  !DBI::dbExistsTable(con, "version_history_backfill") && history_rows(con) > 0
}

history_rows <- function(con) {
  if (!DBI::dbExistsTable(con, "package_version_history")) return(0L)
  DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM package_version_history")$n
}

#' The releases in CRAN's archive, for add_archived_releases(), or NULL and a
#' warning in the log when its index cannot be read or cannot be whole.
#'
#' Old releases can wait for the next update that reads the index. An event no
#' update records is lost, so the update goes on without them. Only before the
#' archive was first added is it an error: the table then lacks the old releases
#' of packages that left CRAN, and one that returns would be recorded as new.
#'
#' An index with fewer than 95% of the older releases in the table is not whole.
#' CRAN hardly ever removes a file: of 177,631 releases recorded by December
#' 2026 it had removed 14. The table's older releases are its rows less one for
#' each of the `n_current` packages on CRAN.
read_archived_releases <- function(con, n_current, read = read_archive_index) {
  tryCatch({
    releases <- archive_releases(read())
    older <- history_rows(con) - n_current
    if (nrow(releases) < 0.95 * older) {
      stop("CRAN's archive index is not whole: it lists ", nrow(releases),
           " releases, the table has ", older, " older ones", call. = FALSE)
    }
    releases
  }, error = function(e) {
    if (!archive_added_before(con)) stop(e)
    cat("::warning::No older releases added. ", conditionMessage(e), "\n", sep = "")
    NULL
  })
}

#' Add the releases package_version_history does not have. A release it has
#' keeps its row as it is. Records no event. Returns the number of rows added.
add_archived_releases <- function(con, releases) {
  ensure_version_history(con)
  DBI::dbWithTransaction(con, DBI::dbExecute(con, "
    INSERT OR IGNORE INTO package_version_history (package, version, published, size_kb, source)
    VALUES (?, ?, ?, ?, 'cran')", params = unname(as.list(releases))))
}
