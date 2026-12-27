# Loaded as R_PROFILE_USER when tests run scripts/update.R: CRAN is the little
# repository at CRAN_STUB_REPO, its archive index is the file CRAN_STUB_ARCHIVE or
# has one old package, and addresses that match CRAN_STUB_DOWN fail.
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
# The two lists of tarballs that update.R downloads.
download.file <- function(url, destfile, ...) {
  down <- Sys.getenv("CRAN_STUB_DOWN")
  if (nzchar(down) && grepl(down, url)) stop("cannot open URL '", url, "'")
  if (endsWith(url, "/archive.rds")) {
    archive <- Sys.getenv("CRAN_STUB_ARCHIVE")
    if (nzchar(archive)) return(file.copy(archive, destfile, overwrite = TRUE))
    return(saveRDS(list(gone = data.frame(size = 4096, mtime = as.POSIXct("2012-05-01", tz = "UTC"),
                                          row.names = "gone/gone_0.1.tar.gz")), destfile))
  }
  writeLines(paste0('<td><a href="cli_3.6.6.tar.gz">cli_3.6.6.tar.gz</a></td>',
                    '<td align="right">2026-04-09 11:50  </td><td align="right">1.2M</td>'), destfile)
}
Sys.sleep <- function(time) NULL
