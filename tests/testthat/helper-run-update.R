# Runs scripts/update.R offline in dir, with fixtures/cran-repo as CRAN, and
# returns the exit status and the output lines. script is the update.R to run,
# for a test that needs another repository around it.
.update_script <- normalizePath(file.path("..", "..", "scripts", "update.R"))
.stub_profile  <- normalizePath(file.path("fixtures", "run-update", "stubs.R"))
.stub_repo     <- paste0("file://", normalizePath(file.path("fixtures", "cran-repo")))

.run_update <- function(dir, script = .update_script) {
  out <- withr::with_dir(dir, suppressWarnings(system2("Rscript",
    c(shQuote(script), "feed.db"),
    env = c(paste0("R_PROFILE_USER=", .stub_profile), paste0("CRAN_STUB_REPO=", .stub_repo)),
    stdout = TRUE, stderr = TRUE)))
  list(status = if (is.null(attr(out, "status"))) 0L else attr(out, "status"), out = out)
}

.db_query <- function(dir, sql) {
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "feed.db"))
  on.exit(DBI::dbDisconnect(con))
  DBI::dbGetQuery(con, sql)
}
