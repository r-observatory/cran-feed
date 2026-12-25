# What the workflows must keep: a missing description fails a pull request and
# never costs a run its release.
.workflow_lines <- function(file) {
  readLines(normalizePath(file.path("..", "..", ".github", "workflows", file)))
}

test_that("a missing description fails a pull request and not the update", {
  suite <- "        run: Rscript tests/testthat.R"
  update <- .workflow_lines("update.yml")
  at <- which(update == suite)
  expect_length(at, 1L)
  expect_match(update[at - 1L], '^          SKIP_DICTIONARY_TEST: "true"$')

  test <- .workflow_lines("test.yml")
  expect_true(suite %in% test)
  expect_true("  pull_request:" %in% test)
  expect_true("    branches: [main]" %in% test)
  expect_false(any(grepl("SKIP_DICTIONARY_TEST:", test, fixed = TRUE)))
  # The same packages as the update.
  packages <- function(lines) sort(trimws(grep("^            any::", lines, value = TRUE)))
  expect_gt(length(packages(test)), 0L)
  expect_equal(packages(test), packages(update))
})
