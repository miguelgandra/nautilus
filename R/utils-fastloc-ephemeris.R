# GPS broadcast navigation and cache. Times on the navigation axis are seconds
# since the Unix epoch with GPS calendar labels, without a UTC leap-second fold.
.fastlocLeapEpochs <- as.numeric(as.POSIXct(c("1981-07-01", "1982-07-01", "1983-07-01", "1985-07-01",
                        "1988-01-01", "1990-01-01", "1991-01-01", "1992-07-01",
                        "1993-07-01", "1994-07-01", "1996-01-01", "1997-07-01",
                        "1999-01-01", "2006-01-01", "2009-01-01", "2012-07-01",
                        "2015-07-01", "2017-01-01"), tz = "UTC"))

.fastlocGpsTime <- function(utc) {
  as.numeric(utc) + findInterval(as.numeric(utc), .fastlocLeapEpochs)
}

.fastlocUtcTime <- function(gps) {
  gps_epochs <- .fastlocLeapEpochs + seq_along(.fastlocLeapEpochs)
  # POSIXct cannot represent the inserted second itself.
  offset <- findInterval(gps, gps_epochs)
  utc <- gps - offset
  utc[which(gps >= c(gps_epochs, Inf)[offset + 1L] - 1)] <- NA_real_
  .POSIXct(utc, "UTC")
}

.fastlocReadNav <- function(path) {
  con <- gzfile(path, "rt")
  on.exit(close(con))
  lines <- readLines(con, warn = FALSE)
  end <- match("END OF HEADER", trimws(substr(lines, 61L, 80L)))
  version <- .asNumericSafe(substr(lines[1L], 1L, 9L))
  if (length(lines) < 2L || is.na(end) || !is.finite(version) ||
      !version %in% c(3, 3.01, 3.02, 3.03, 3.04, 3.05) || substr(lines[1L], 21L, 21L) != "N") {
    stop("expected a RINEX 3 broadcast navigation file", call. = FALSE)
  }
  first <- which(seq_along(lines) > end & grepl("^G[0-9]{2} ", lines))
  if (!length(first) || max(first) + 7L > length(lines) ||
      any(!vapply(first, function(i) all(substr(lines[i + 1:7], 1L, 4L) == "    "), logical(1)))) {
    stop("missing or truncated GPS navigation records", call. = FALSE)
  }
  num <- function(x) .asNumericSafe(chartr("Dd", "Ee", x))
  fields <- c("iode", "crs", "delta_n", "m0", "cuc", "ecc", "cus", "sqrt_a", "toe_s",
              "cic", "omega0", "cis", "i0", "crc", "omega", "omega_dot", "idot", "l2",
              "week", "l2p", "ura", "health", "tgd", "iodc", "tx_s", "fit", "spare1", "spare2")
  starts <- 5L + 19L * 0:3
  records <- vapply(first, function(i) {
    block <- lines[i + 1:7]
    num(as.vector(t(vapply(starts, function(j) substr(block, j, j + 18L), character(7L)))))
  }, numeric(length(fields)))
  # Store only orbit/clock and applicability fields used by the solver.
  nav <- data.table::as.data.table(t(records))
  data.table::setnames(nav, fields)
  h <- lines[first]
  nav$prn <- as.integer(substr(h, 2L, 3L))
  nav$toc <- as.numeric(as.POSIXct(substr(h, 5L, 23L), format = "%Y %m %d %H %M %S", tz = "UTC"))
  nav$af0 <- num(substr(h, 24L, 42L))
  nav$af1 <- num(substr(h, 43L, 61L))
  nav$af2 <- num(substr(h, 62L, 80L))
  required <- c("prn", "toc", "af0", "af1", "af2", "week", "toe_s", "health", "tgd", fields[2:17])
  if (any(!vapply(nav[, required, with = FALSE], function(x) all(is.finite(x)), logical(1))) ||
      any(nav$sqrt_a < 4000 | nav$sqrt_a > 6000 | nav$ecc < 0 | nav$ecc >= 1 |
          nav$toe_s < 0 | nav$toe_s >= 604800 | !nav$prn %in% 1:32)) {
    stop("invalid GPS navigation record", call. = FALSE)
  }
  week <- 604800
  nav$toe <- as.numeric(as.POSIXct("1980-01-06", tz = "UTC")) + nav$week * week + nav$toe_s
  if (any(abs(nav$toe - nav$toc) > week / 2)) stop("inconsistent RINEX GPS week", call. = FALSE)
  # Blank RINEX fit fields use the nominal four-hour LNAV fit interval.
  half_fit <- ifelse(is.finite(nav$fit) & nav$fit > 0, nav$fit, 4) * 1800
  tx <- nav$toe + nav$tx_s - nav$toe_s
  tx <- nav$toe + (tx - nav$toe + week / 2) %% week - week / 2
  tx[!is.finite(nav$tx_s) | abs(nav$tx_s) > 2 * week] <- -Inf
  nav$valid_from <- pmax(nav$toe - half_fit, nav$toc - half_fit, tx)
  nav$valid_to <- pmin(nav$toe + half_fit, nav$toc + half_fit)
  nav
}

.fastlocNavFile <- function(path, source) {
  info <- data.frame(path = normalizePath(path, mustWork = TRUE), source = source,
                     md5 = unname(tools::md5sum(path)), stringsAsFactors = FALSE)
  nav <- .fastlocReadNav(path)
  nav$ephemeris_md5 <- info$md5
  list(nav = nav, info = info)
}

.fastlocGetNav <- function(day, cache.dir, offline, mixed = FALSE) {
  year <- format(day, "%Y")
  doy <- format(day, "%j")
  files <- c(paste0("BRDC00WRD_R_", year, doy, "0000_01D_GN.rnx.gz"),
             paste0("BRDC00IGS_R_", year, doy, "0000_01D_MN.rnx.gz"))
  if (mixed) files <- files[2L]
  urls <- paste("https://igs.bkg.bund.de/root_ftp/IGS/BRDC", year, doy, files, sep = "/")
  missing <- function(message) list(nav = NULL, info = NULL, issue = message)
  day_start <- .fastlocGpsTime(as.POSIXct(day, tz = "UTC"))
  valid <- function(nav) any(nav$health == 0 & nav$valid_to > day_start & nav$valid_from < day_start + 86400)
  for (i in seq_along(files)) {
    path <- file.path(cache.dir, files[i])
    if (!file.exists(path)) next
    result <- tryCatch(.fastlocNavFile(path, urls[i]), error = function(e) NULL)
    if (!is.null(result) && valid(result$nav)) return(result)
  }
  if (offline) return(missing("no usable cached ephemeris"))
  if (!dir.exists(cache.dir)) dir.create(cache.dir, recursive = TRUE, showWarnings = FALSE)
  if (!dir.exists(cache.dir)) return(missing("could not create the ephemeris cache"))
  for (i in seq_along(files)) {
    tmp <- tempfile("nav-", tmpdir = cache.dir, fileext = ".gz")
    result <- tryCatch({
      ok <- suppressWarnings(utils::download.file(urls[i], tmp, mode = "wb", quiet = TRUE)) == 0L
      if (!isTRUE(ok)) stop("download failed")
      # Some servers return a text error page with HTTP success.
      if (!identical(readBin(tmp, "raw", n = 2L), as.raw(c(31, 139)))) stop("expected gzip")
      file <- .fastlocNavFile(tmp, urls[i])
      if (!valid(file$nav)) stop("navigation file lacks coverage for this date")
      path <- file.path(cache.dir, files[i])
      if (suppressWarnings(file.rename(tmp, path))) {
        file$info$path <- normalizePath(path)
        file
      } else {
        existing <- .fastlocNavFile(path, urls[i])
        if (!valid(existing$nav)) stop("could not publish navigation file to the cache")
        existing
      }
    }, error = function(e) NULL, finally = unlink(tmp))
    if (!is.null(result)) return(result)
  }
  missing("daily broadcast ephemeris unavailable from BKG")
}

.fastlocTrimCache <- function(dir) {
  files <- list.files(dir, "^BRDC00(WRD|IGS)_R_[0-9]{11}_01D_[GM]N\\.rnx\\.gz$", full.names = TRUE)
  stat <- file.info(files)
  recent <- order(stat$mtime, decreasing = TRUE, na.last = NA)
  bytes <- cumsum(stat$size[recent])
  unlink(files[recent[which(bytes > 128 * 1024^2)]])
}

# Select one healthy broadcast issue per PRN covering the complete transmit-time
# search. Incomplete time coverage must not exclude competing clock hypotheses.
.fastlocSelectNav <- function(nav, prn, gps, window) {
  if (is.null(nav) || !nrow(nav)) return(NULL)
  matches <- which(nav$prn %in% prn & nav$health == 0 &
                     nav$valid_from <= gps - window - 0.13 & nav$valid_to >= gps + window - 0.05)
  eligible <- nav[matches, ]
  if (!nrow(eligible)) return(NULL)
  eligible <- eligible[order(abs(eligible$toe - gps), -eligible$valid_from), ]
  eligible[match(intersect(prn, eligible$prn), eligible$prn), ]
}
