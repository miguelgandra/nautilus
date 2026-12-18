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
