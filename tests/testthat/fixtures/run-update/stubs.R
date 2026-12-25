# Loaded as R_PROFILE_USER when tests run scripts/update.R: CRAN is the little
# repository at CRAN_STUB_REPO, no package has an archive, and nothing else can
# be read from the web.
local({
  repo <- Sys.getenv("CRAN_STUB_REPO")
  replace <- function(pkg, name, fn) {
    ns <- asNamespace(pkg)
    unlockBinding(name, ns)
    assign(name, fn, envir = ns)
    lockBinding(name, ns)
  }
  available <- utils::available.packages
  replace("utils", "available.packages", function(repos, ...) available(repos = repo, ...))
  replace("tools", "CRAN_package_db", function(...) {
    path <- file.path(sub("^file://", "", repo), "src", "contrib", "PACKAGES")
    db <- as.data.frame(read.dcf(path), stringsAsFactors = FALSE)
    db$Title <- paste("The package", db$Package)
    db$Description <- "What it does."
    db$Maintainer <- "Ada Lovelace <ada@example.org>"
    db
  })
})
# The index of current tarballs that update.R downloads.
download.file <- function(url, destfile, ...) {
  writeLines(paste0('<td><a href="cli_3.6.6.tar.gz">cli_3.6.6.tar.gz</a></td>',
                    '<td align="right">2026-04-09 11:50  </td><td align="right">1.2M</td>'), destfile)
}
readLines <- function(con = stdin(), ...) {
  if (is.character(con) && grepl("^https?://", con)) {
    warning("cannot open URL '", con, "': HTTP status was '404 Not Found'")
    stop("cannot open the connection")
  }
  base::readLines(con, ...)
}
