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

# Coordinate transforms, satellite propagation and snapshot solving ----

# WGS84 and GPS LNAV constants. The phase of the L1 C/A code repeats every ms.
.fastlocC <- 299792458
.fastlocPeriod <- .fastlocC / 1000
# WC range counts divide each of the 1023 C/A chips into 32 subdivisions.
.fastlocRangeCounts <- 1023 * 32
.fastlocMaxClockWindow <- 120
.fastlocA <- 6378137
.fastlocE2 <- 6.6943799901413165e-3

.fastlocEcef <- function(lon, lat, height) {
  n <- .fastlocA / sqrt(1 - .fastlocE2 * sin(lat)^2)
  c((n + height) * cos(lat) * cos(lon), (n + height) * cos(lat) * sin(lon),
    (n * (1 - .fastlocE2) + height) * sin(lat))
}

.fastlocFrame <- function(seed, height) {
  lon <- seed[1L] * pi / 180
  lat <- seed[2L] * pi / 180
  list(origin = .fastlocEcef(lon, lat, height), east = c(-sin(lon), cos(lon), 0),
       north = c(-sin(lat) * cos(lon), -sin(lat) * sin(lon), cos(lat)), height = height)
}

.fastlocReceiver <- function(frame, en) {
  xyz <- frame$origin + en[1L] * frame$east + en[2L] * frame$north
  b <- .fastlocA * sqrt(1 - .fastlocE2)
  p <- sqrt(sum(xyz[1:2]^2))
  theta <- atan2(xyz[3L] * .fastlocA, p * b)
  lon <- atan2(xyz[2L], xyz[1L])
  lat <- atan2(xyz[3L] + .fastlocE2 / (1 - .fastlocE2) * b * sin(theta)^3,
               p - .fastlocE2 * .fastlocA * cos(theta)^3)
  up <- c(cos(lat) * cos(lon), cos(lat) * sin(lon), sin(lat))
  list(xyz = .fastlocEcef(lon, lat, frame$height), up = up, lon = lon * 180 / pi, lat = lat * 180 / pi)
}

# IS-GPS-200 LNAV user equations, including relativistic clock and L1 TGD.
.fastlocSatellite <- function(nav, tx) {
  mu <- 3.986005e14
  earth_rate <- 7.2921151467e-5
  a <- nav$sqrt_a^2
  dt <- tx - nav$toe
  mean_anomaly <- nav$m0 + (sqrt(mu / a^3) + nav$delta_n) * dt
  ecc_anomaly <- mean_anomaly
  for (i in seq_len(8L)) {
    ecc_anomaly <- ecc_anomaly - (ecc_anomaly - nav$ecc * sin(ecc_anomaly) - mean_anomaly) /
      (1 - nav$ecc * cos(ecc_anomaly))
  }
  true_anomaly <- atan2(sqrt(1 - nav$ecc^2) * sin(ecc_anomaly), cos(ecc_anomaly) - nav$ecc)
  phi <- true_anomaly + nav$omega
  cp <- cos(2 * phi)
  sp <- sin(2 * phi)
  u <- phi + nav$cuc * cp + nav$cus * sp
  r <- a * (1 - nav$ecc * cos(ecc_anomaly)) + nav$crc * cp + nav$crs * sp
  inc <- nav$i0 + nav$idot * dt + nav$cic * cp + nav$cis * sp
  ascending <- nav$omega0 + (nav$omega_dot - earth_rate) * dt - earth_rate * nav$toe_s
  x <- r * cos(u)
  y <- r * sin(u)
  clock_t <- tx - nav$toc
  clock <- nav$af0 + nav$af1 * clock_t + nav$af2 * clock_t^2 -
    4.442807633e-10 * nav$ecc * nav$sqrt_a * sin(ecc_anomaly) - nav$tgd
  list(xyz = cbind(x * cos(ascending) - y * cos(inc) * sin(ascending),
                   x * sin(ascending) + y * cos(inc) * cos(ascending), y * sin(inc)), clock = clock)
}

.fastlocRange <- function(nav, gps, receiver) {
  flight <- rep(0.08, nrow(nav))
  for (i in seq_len(3L)) {
    sat <- .fastlocSatellite(nav, gps - flight)
    earth_angle <- 7.2921151467e-5 * flight
    c_angle <- cos(earth_angle)
    s_angle <- sin(earth_angle)
    xyz <- cbind(c_angle * sat$xyz[, 1L] + s_angle * sat$xyz[, 2L],
                 -s_angle * sat$xyz[, 1L] + c_angle * sat$xyz[, 2L], sat$xyz[, 3L])
    delta <- sweep(xyz, 2L, receiver$xyz)
    distance <- sqrt(rowSums(delta^2))
    flight <- distance / .fastlocC
  }
  list(range = distance - .fastlocC * sat$clock,
       visible = as.vector(delta %*% receiver$up) / distance >= sin(-2 * pi / 180))
}

.fastlocFit <- function(nav, observed, gps, frame, start, radius, window) {
  # Eliminate the common code bias by centering. The fitted coarse seconds
  # change the satellite states and remain distinct from that nuisance bias.
  center <- function(x) x - mean(x)
  target <- center(observed)
  state <- start[seq_len(if (window > 0) 3L else 2L)]
  predict <- function(x) .fastlocRange(nav, gps + if (window > 0) x[3L] else 0,
                                       .fastlocReceiver(frame, x[1:2]))
  increments <- c(5, 5, 0.1)[seq_along(state)]
  jacobian <- function(x, prediction) {
    vapply(seq_along(x), function(i) {
      shifted <- x
      shifted[i] <- shifted[i] + increments[i]
      center((predict(shifted)$range - prediction) / increments[i])
    }, numeric(nrow(nav)))
  }
  for (i in seq_len(12L)) {
    pred <- predict(state)
    residual <- target - center(pred$range)
    j <- jacobian(state, pred$range)
    q <- qr(j, tol = 1e-7)
    if (q$rank < length(state)) return(NULL)
    step <- qr.coef(q, residual)
    if (all(abs(step) < c(0.05, 0.05, 0.001)[seq_along(step)])) break
    improved <- FALSE
    for (fraction in 2^-(0:7)) {
      trial <- state + fraction * step
      if (sqrt(sum(trial[1:2]^2)) > radius || (window > 0 && abs(trial[3L]) > window)) next
      if (sum((target - center(predict(trial)$range))^2) >= sum(residual^2)) next
      state <- trial
      improved <- TRUE
      break
    }
    if (!improved) return(NULL)
  }
  pred <- predict(state)
  j <- jacobian(state, pred$range)
  scale <- sqrt(colSums(j^2))
  if (any(scale == 0) || kappa(sweep(j, 2L, scale, "/"), exact = TRUE) > 100) return(NULL)
  residual <- target - center(pred$range)
  q <- qr(j, tol = 1e-7)
  if (q$rank < length(state) || any(!pred$visible) ||
      !all(abs(qr.coef(q, residual)) < c(0.1, 0.1, 0.002)[seq_along(state)])) return(NULL)
  rms <- sqrt(mean(residual^2))
  sigma <- max(10, sqrt(sum(residual^2) / (nrow(nav) - length(state) - 1L)))
  time_se <- if (window > 0) sigma * sqrt(solve(crossprod(j))[3L, 3L]) else 0
  list(east = state[1L], north = state[2L], clock = if (window > 0) state[3L] else 0,
       time_se = time_se, rms = rms, residual = residual, prn = nav$prn)
}

.fastlocCandidates <- function(nav, phase, gps, frame, radius, window, max_rms) {
  xy <- seq(-floor(radius / 45000), floor(radius / 45000)) * 45000
  ts <- if (window > 0) unique(c(0, seq(-window, window, length.out = 1L + ceiling(2 * window / 30)))) else 0
  starts <- expand.grid(east = xy, north = xy, clock = ts)
  starts <- starts[rowSums(starts[1:2]^2) <= radius^2, , drop = FALSE]
  starts <- as.matrix(starts)
  families <- new.env(hash = TRUE, parent = emptyenv())
  for (i in seq_len(nrow(starts))) {
    start <- starts[i, ]
    pred <- .fastlocRange(nav, gps + start[3L], .fastlocReceiver(frame, start[1:2]))$range
    offset <- (phase - pred + .fastlocPeriod / 2) %% .fastlocPeriod - .fastlocPeriod / 2
    integers <- outer(pred - phase, offset, "+") / .fastlocPeriod
    integers <- round(integers)
    integers <- unique(sweep(integers, 2L, integers[1L, ]), MARGIN = 2L)
    for (j in seq_len(ncol(integers))) {
      key <- paste(integers[, j], collapse = ",")
      observed <- phase + integers[, j] * .fastlocPeriod
      cost <- stats::var(observed - pred)
      previous <- families[[key]]
      if (is.null(previous) || cost < previous$cost) {
        families[[key]] <- list(start = start, observed = observed, cost = cost)
      }
    }
  }
  candidates <- list()
  for (key in ls(families)) {
    family <- families[[key]]
    fit <- .fastlocFit(nav, family$observed, gps, frame, family$start, radius, window)
    if (!is.null(fit) && fit$rms <= max_rms && max(abs(fit$residual)) <= 2 * max_rms) {
      fit$score <- fit$rms
      candidates[[length(candidates) + 1L]] <- fit
    } else if (nrow(nav) >= 6L) {
      # Refit with one bad measurement omitted; the score retains an explicit
      # cost for that omission when comparing satellite subsets.
      for (j in seq_len(nrow(nav))) {
        subset <- .fastlocFit(nav[-j, ], family$observed[-j], gps, frame, family$start, radius, window)
        if (is.null(subset) || subset$rms > max_rms || max(abs(subset$residual)) > 2 * max_rms) next
        subset$score <- sqrt((sum(subset$residual^2) + (2 * max_rms)^2) / nrow(nav))
        candidates[[length(candidates) + 1L]] <- subset
      }
    }
  }
  candidates[order(vapply(candidates, function(x) x$score, numeric(1L)))]
}

.fastlocSolveSnapshot <- function(sats, gps, nav, frame, radius, window, max_rms) {
  if (nrow(sats) < 5L) return(list(status = "too_few_satellites"))
  eph <- .fastlocSelectNav(nav, sats$prn, gps, window)
  if (is.null(eph)) return(list(status = "missing_ephemeris"))
  coverage <- data.frame(prn = eph$prn, toe_gps = eph$toe, ephemeris_md5 = eph$ephemeris_md5 %||% NA_character_)
  if (nrow(eph) < 5L) return(list(status = "missing_ephemeris", coverage = coverage))
  match_prn <- match(eph$prn, sats$prn)
  # WC 15-bit Range increases in the opposite direction to code delay.
  phase <- ((-sats$range[match_prn] / .fastlocRangeCounts) %% 1) * .fastlocPeriod
  candidates <- .fastlocCandidates(eph, phase, gps, frame, radius, window, max_rms)
  if (!length(candidates)) return(list(status = "no_acceptable_fit", coverage = coverage))
  best <- candidates[[1L]]
  distinct <- vapply(candidates, function(x) {
    sqrt((x$east - best$east)^2 + (x$north - best$north)^2) > 100 || abs(x$clock - best$clock) > 1
  }, logical(1))
  candidate_summary <- data.frame(
    east_m = vapply(candidates, `[[`, numeric(1L), "east"),
    north_m = vapply(candidates, `[[`, numeric(1L), "north"),
    clock_s = vapply(candidates, `[[`, numeric(1L), "clock"),
    score_m = vapply(candidates, `[[`, numeric(1L), "score"))
  result <- list(status = "ambiguous", candidates = candidate_summary, coverage = coverage)
  if (any(distinct) && min(candidate_summary$score_m[distinct]) - best$score < max(15, 0.25 * best$score)) return(result)
  result$status <- "solved"
  result$fit <- best
  result$receiver <- .fastlocReceiver(frame, c(best$east, best$north))
  result
}
