# dictionary.csv against the feed.db that scripts/update.R writes.
if (!exists("read_dictionary", mode = "function")) {
  source(normalizePath(file.path("..", "..", "scripts", "dictionary.R")))
}
.dictionary_csv <- normalizePath(file.path("..", "..", "dictionary.csv"), mustWork = FALSE)

test_that("the run publishes a description of every table and column", {
  # The daily job sets this: a missing description must not cost a run.
  skip_if(nzchar(Sys.getenv("SKIP_DICTIONARY_TEST")), "SKIP_DICTIONARY_TEST is set")
  dir <- withr::local_tempdir()
  r <- .run_update(dir)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  rows <- read_dictionary(.dictionary_csv)
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "feed.db"))
  withr::defer(DBI::dbDisconnect(con))
  expect_setequal(setdiff(DBI::dbListTables(con), "sqlite_sequence"),
                  c("packages", "package_versions", "reverse_dependencies",
                    "package_version_history", "version_history_backfill",
                    "version_history_backfill_state", "data_dictionary"))
  expect_equal(dictionary_problems(con, rows), character(0))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_equal(m$tables$data_dictionary, nrow(rows))
  # A corrected text may have fewer rows, so the next run is not held to them.
  expect_false("data_dictionary" %in% names(m$coverage))
  expect_true(sprintf("| Column descriptions | %d |", nrow(rows)) %in%
                readLines(file.path(dir, "release_notes.md")))
})

# With a dictionary of its own, so that a fault in dictionary.csv cannot fail it.
test_that("a dictionary that cannot be read is a warning, and the last one stays", {
  repo <- withr::local_tempdir()
  file.copy(dirname(.update_script), repo, recursive = TRUE)
  script <- file.path(repo, "scripts", "update.R")
  csv <- file.path(repo, "dictionary.csv")
  dir <- withr::local_tempdir()
  writeLines(c('"table_name","column_name","description","unit","null_means","source"',
               '"packages","","One row per package.","","",""'), csv)
  r <- .run_update(dir, script = script)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  before <- jsonlite::fromJSON(file.path(dir, "manifest.json"))
  expect_equal(before$tables$data_dictionary, 1L)

  writeLines('"table_name","description"', csv)
  r <- .run_update(dir, script = script)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_true(any(grepl("^::warning::data_dictionary not written: .*no column", r$out)))
  expect_equal(.db_query(dir, "SELECT description FROM data_dictionary")$description,
               "One row per package.")
  expect_equal(.db_query(dir, "SELECT COUNT(*) AS n FROM packages")$n, 4L)
  # The notes count the descriptions that are still there.
  expect_true("| Column descriptions | 1 |" %in% readLines(file.path(dir, "release_notes.md")))
})
