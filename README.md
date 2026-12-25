# CRAN Feed

Tracks new, updated, and removed packages on [CRAN](https://cran.r-project.org) every 6 hours. Each run publishes a SQLite database, `feed.db` (about 100 MB, not compressed), as a GitHub release.

The `packages` table holds every package on CRAN now. The `package_versions` table is a log of additions, updates, and removals. The `reverse_dependencies` table maps each package to the packages that depend on it. The `package_version_history` table lists releases with their dates and download sizes.

For CRAN's data together with the other R Observatory sources, use [r-observatory/data](https://github.com/r-observatory/data) or the site, [observe.rstats.dev](https://observe.rstats.dev).

## Data Access

### Download the latest database

**CLI:**

```bash
gh release download --repo r-observatory/cran-feed --pattern "feed.db"
```

**R:**

```r
options(timeout = 600)  # R stops a download after 60 seconds otherwise
download.file(
  "https://github.com/r-observatory/cran-feed/releases/latest/download/feed.db",
  "feed.db", mode = "wb"
)
```

**Python:**

```python
import urllib.request
urllib.request.urlretrieve(
    "https://github.com/r-observatory/cran-feed/releases/latest/download/feed.db",
    "feed.db"
)

import sqlite3
con = sqlite3.connect("feed.db")
print(con.execute("""
    SELECT package, version, event_type, detected_at
    FROM package_versions
    ORDER BY detected_at DESC
    LIMIT 10
""").fetchall())
con.close()
```

### Example R Queries

```r
library(RSQLite)
con <- dbConnect(SQLite(), "feed.db")

# Recent events (last 50)
dbGetQuery(con, "
  SELECT package, version, event_type, detected_at
  FROM package_versions
  ORDER BY detected_at DESC
  LIMIT 50
")

# Current packages (first 10)
dbGetQuery(con, "
  SELECT name, version, published, maintainer
  FROM packages
  ORDER BY name
  LIMIT 10
")

# Reverse dependencies for a package
dbGetQuery(con, "
  SELECT rev_package, type
  FROM reverse_dependencies
  WHERE package = 'ggplot2'
  ORDER BY type, rev_package
")

dbDisconnect(con)
```

## What to know before you use it

- Recording began on 2026-03-10. Events from before then were rebuilt from the dates of CRAN's tarballs, so they have the day of publication and no time (`T00:00:00Z`), and there is no `removed` event before March 2026. For earlier removals, with CRAN's reasons, use [cran-archive](https://github.com/r-observatory/cran-archive).
- About 5,100 packages that were already on CRAN that day have their `new` event at `2026-03-10T12:42:26Z`, and `first_published` takes that value. It is not when they were first published: for those, use the earliest `published` in `package_version_history`.
- `removal_reason` is always `no longer on CRAN` here. In `observatory.db` it is replaced by CRAN's own reason where there is one.
- `is_archived` is always 0: a package that leaves CRAN leaves `packages`.
- `reverse_dependencies` also has rows for the packages that ship with R, such as `methods` and `stats`, and one row per kind of dependency, so count with `DISTINCT rev_package`.
- `package_version_history` does not have every release; see below.

A package that declares `OS_type: windows`, or that needs a newer R than the one the pipeline runs, is tracked like any other. A package listed for the first time whose first release is more than 30 days old was hidden rather than new, so it gets its past releases as events instead of one `new` event dated today.

## Schema

### packages

| Column | Type | Notes |
|--------|------|-------|
| name | TEXT | PRIMARY KEY |
| version | TEXT | |
| title | TEXT | |
| description | TEXT | |
| maintainer | TEXT | Parsed name |
| maintainer_email | TEXT | Parsed email |
| license | TEXT | |
| depends | TEXT | |
| imports | TEXT | |
| suggests | TEXT | |
| linking_to | TEXT | |
| needs_compilation | TEXT | |
| published | TEXT | |
| cran_url | TEXT | |
| first_published | TEXT | Earliest "new" event |
| is_archived | INTEGER | Always 0 |
| updated_at | TEXT | |

### package_versions

| Column | Type | Notes |
|--------|------|-------|
| id | INTEGER | PRIMARY KEY AUTOINCREMENT |
| package | TEXT | NOT NULL |
| version | TEXT | |
| event_type | TEXT | NOT NULL (new, updated, removed) |
| previous_version | TEXT | |
| removal_reason | TEXT | `no longer on CRAN` on a removal, NULL otherwise |
| detected_at | TEXT | NOT NULL |
| published | TEXT | |

Indexes: `idx_pv_package`, `idx_pv_detected`, `idx_pv_event`

### reverse_dependencies

| Column | Type | Notes |
|--------|------|-------|
| package | TEXT | NOT NULL |
| rev_package | TEXT | NOT NULL |
| type | TEXT | NOT NULL (depends, imports, suggests, linking_to) |

PRIMARY KEY: (package, rev_package, type)
Index: `idx_revdep_pkg`

### package_version_history

Releases with the size of their **compressed** `.tar.gz` as CRAN's listing rounds
it. The code-metrics streams measure uncompressed source bytes, which is a
different quantity (a median of ~2545x this column across the releases both
cover, where a KB-to-bytes conversion would be a flat 1024x). Do not treat the
two as interchangeable. For the exact size in bytes and the hashes of every
source tarball on CRAN, use `cran_tarballs` in
[cran-archive](https://github.com/r-observatory/cran-archive).

| Column | Type | Notes |
|--------|------|-------|
| package | TEXT | NOT NULL |
| version | TEXT | NOT NULL |
| published | TEXT | Release date as CRAN's index reports it |
| size_kb | REAL | Compressed tarball size in KB |
| source | TEXT | `cran` (the CRAN index) or `github-mirror` (fallback; no size) |

PRIMARY KEY: (package, version)
Indexes: `idx_pvh_package`, `idx_pvh_published`

Filled from two directions:

- **Current releases** are read on every 6-hourly update from CRAN's
  `/src/contrib/` index, so the newest release of every package on CRAN is
  there.
- **Older releases** come from the manual
  `Backfill Version History (CRAN archive)` workflow, which walks
  `/src/contrib/Archive/<pkg>/` one package at a time and has not covered every
  package. `version_history_backfill` lists the packages it has walked, and
  `manifest.json` reports `complete: false`.

On 2026-12-24 the table lacked 34,249 of the 211,851 source tarballs CRAN lists.
Most belong to packages that have left CRAN, but 1,850 packages on CRAN miss at
least one release. About 2,600 of the missing ones are from March to July 2026,
when only the archive workflow wrote this table and it skipped packages it
already knew. The update has recorded new releases since 2026-08-15, but it does
not go back for those.

`version_history_backfill_state` records that the list of walked packages was
seeded once, so that a feed.db rebuilt from scratch does not take every package
for already walked.

### data_dictionary

What each table and column means.

## Update Schedule

A run starts every 6 hours, at 00:00, 06:00, 12:00 and 18:00 UTC, and publishes a new release about 6 minutes later, tagged `vYYYYMMDD-HHMMSS`. Earlier releases stay. The archive backfill of `package_version_history` is a separate, manual workflow.

To see how fresh the data is, read `generated_at` in [manifest.json](https://github.com/r-observatory/cran-feed/releases/latest/download/manifest.json), which also lists the rows per table and the size and sha256 of `feed.db`.

For maintainers: when a package has no events yet and the backfill has not walked it, the update first reads its CRAN archive listing, adds the archived releases to `package_version_history` and marks the package as walked, so its first event is its real first release. A listing that fails to load is tried again a few times with a longer wait each time, except a 404, which means the package has no archive. If it still cannot be read the update stops and the next one tries again.

## License

The data originates from CRAN. This pipeline code is available under the MIT License.

## Feedback

Found a bug, a wrong number, or a missing package? Report it at [r-observatory/feedback](https://github.com/r-observatory/feedback/issues/new/choose). All feedback about R Observatory, the site, the data, and the pipelines, is tracked in one place.
