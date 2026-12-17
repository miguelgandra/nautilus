#######################################################################################################
# Dive detection internals ############################################################################
#######################################################################################################
#
# The primitive: a dive is a vertical excursion of the depth trace away from a REFERENCE LEVEL b(t),
# detected by two-threshold hysteresis with a prominence criterion, and bounded by a return to within
# a band of that reference.
#
# Everything taxon-specific is expressed as a choice of b(t) and a sign, never as a special case:
#   reference = "surface"  -> b(t) = 0                (air-breathers; zero anchored by surfacing)
#   reference = "baseline" -> b(t) = running estimate (fish that never surface; benthic resters)
#   direction = "down"/"up"/"both"                    (excursion sign relative to b(t))
#
# WHY HYSTERESIS IS NOT OPTIONAL. With a single threshold, sensor noise at the crossing splits one
# excursion into many and the dive count becomes a property of the pressure transducer. Measured on a
# real deployment: naive crossing counting gave 163 "dives" at 5 m but 222 at 20 m - impossible for
# nested thresholds unless wiggles inside one deep excursion are being counted separately.


#' Running baseline b(t) for the "baseline" reference.
#'
#' @section Choosing the estimator:
#' The two estimators fail in OPPOSITE regimes and neither is universally correct, which is why the
#' choice is exposed rather than hidden:
#'
#' \itemize{
#'   \item \strong{median} follows a baseline that drifts during a deployment (an animal moving from
#'     shelf to slope). Measured: 13/13 excursions recovered on a 20->220 m drift, where a low
#'     quantile recovered 2/13. But it migrates INTO the excursions once they occupy more than about
#'     half the record (2/13 at 51 percent duty cycle, 0/13 at 67 percent).
#'   \item \strong{quantile} is immune to duty cycle, but on a trending baseline a low quantile tracks
#'     the window's TRAILING EDGE rather than the local level - on a rising trend it reports the depth
#'     the animal held a half-window ago, so the residual never returns to the band and dives never end.
#' }
#'
#' `.diveBaselineRisk()` measures both conditions so the caller can warn when the chosen estimator is
#' in its failing regime.
#' @keywords internal
#' @noRd
.diveBaseline <- function(depth, tnum, control, direction) {
  n <- length(depth)
  if (n < 3L) return(rep(stats::median(depth, na.rm = TRUE), n))
  dt <- stats::median(diff(tnum), na.rm = TRUE)
  if (!is.finite(dt) || dt <= 0) dt <- 1
  k <- max(3L, round((control$baseline.window * 3600) / dt / 2))     # half-width in samples

  if (identical(control$baseline.stat, "median")) {
    b <- .diveRunStat(depth, k, stats::median)
  } else {
    p <- control$baseline.quantile %||% switch(direction, down = 0.10, up = 0.90, 0.50)
    b <- .diveRunStat(depth, k, function(z) stats::quantile(z, p, names = FALSE))
  }
  b[!is.finite(b)] <- stats::median(depth, na.rm = TRUE)
  b
}

#' Centred running statistic, NA-tolerant, with a stride so long records stay tractable.
#'
#' A full per-sample rolling quantile over millions of samples is O(n*k) and unusable at 20 Hz. The
#' statistic is evaluated on a coarse grid and linearly interpolated - the baseline is by construction
#' a slow quantity (hours), so nothing is lost.
#' @keywords internal
#' @noRd
.diveRunStat <- function(x, k, f) {
  n <- length(x)
  stride <- max(1L, floor(k / 8))                       # >= 8 knots per window
  at <- unique(c(seq(1L, n, by = stride), n))
  v <- vapply(at, function(i) {
    z <- x[max(1L, i - k):min(n, i + k)]
    z <- z[is.finite(z)]
    if (!length(z)) NA_real_ else f(z)
  }, numeric(1))
  ok <- is.finite(v)
  if (!any(ok)) return(rep(NA_real_, n))
  stats::approx(at[ok], v[ok], xout = seq_len(n), rule = 2)$y
}

#' Diagnose whether the chosen baseline estimator is in its failing regime.
#'
#' Returns the excursion duty cycle (kills the median above ~0.5) and the baseline trend expressed in
#' window-widths (kills a low quantile once the level moves by more than roughly one threshold per
#' window). Reported, not acted on: the caller warns and the user decides.
#' @keywords internal
#' @noRd
.diveBaselineRisk <- function(depth, baseline, threshold, control, tnum) {
  resid <- depth - baseline
  duty  <- mean(abs(resid) > threshold, na.rm = TRUE)
  span  <- diff(range(tnum, na.rm = TRUE))
  win_s <- control$baseline.window * 3600
  drift <- if (is.finite(span) && span > 0 && length(baseline) > 1) {
    abs(diff(range(baseline, na.rm = TRUE))) * (win_s / span)      # baseline movement per window
  } else 0
  list(duty_cycle = duty, drift_per_window_m = drift,
       median_at_risk   = identical(control$baseline.stat, "median")   && is.finite(duty)  && duty  > 0.5,
       quantile_at_risk = identical(control$baseline.stat, "quantile") && is.finite(drift) && drift > threshold)
}


#' Two-threshold hysteresis over the residual.
#'
#' Returns a data.frame of candidate excursions with the index span and the sign. Contains NO ecology
#' and NO judgement: it is a run-finder over a residual series. Everything that decides whether a run
#' is a dive happens downstream - `.diveSplitOnGaps()` cuts it where the record stopped informing us,
#' `.diveSplitOnProminence()` separates sub-peaks that stand on their own, and
#' `.diveScreenRuns()` applies the duration criterion and flags boundary truncation.
#'
#' NA carries the current state forward here, which is right for the one-sample dropouts this loop
#' exists to tolerate and WRONG for a long one - carried far enough it holds a dive open across hours
#' of missing depth. That is not fixed here, because this function cannot see how long a run of NAs
#' lasts in SECONDS without the `max.gap` rule; `.diveSplitOnGaps()` owns it and cuts what this leaves
#' joined. Keep the two together: relaxing the splitter re-opens the PIN_03 artefact described there.
#' @keywords internal
#' @noRd
.diveRuns <- function(resid, tnum, threshold, band, sign = 1) {
  r <- sign * resid
  n <- length(r)
  if (!n) return(.diveEmptyRuns())
  inside <- rep(FALSE, n)
  state <- FALSE
  # single pass; NA is "no information" and neither opens nor closes a dive
  for (i in seq_len(n)) {
    ri <- r[i]
    if (is.na(ri)) { inside[i] <- state; next }
    if (!state && ri > threshold) state <- TRUE
    else if (state && ri < band)  state <- FALSE
    inside[i] <- state
  }
  if (!any(inside)) return(.diveEmptyRuns())
  d <- diff(c(FALSE, inside, FALSE))
  starts <- which(d == 1); ends <- which(d == -1) - 1L
  data.frame(start_i = starts, end_i = ends, sign = sign, stringsAsFactors = FALSE)
}

#' @keywords internal
#' @noRd
.diveEmptyRuns <- function() data.frame(start_i = integer(0), end_i = integer(0), sign = numeric(0))

#' Split a candidate run wherever the record stops informing us: a gap in TIME, or a run of missing
#' DEPTH longer than `max.gap`.
#'
#' Both are the same event - the record stopped telling us where the animal was - and both must end a
#' dive. Only the time case was handled at first, and a real deployment showed why that is not enough:
#' PIN_03's depth channel went dark for 8.72 h at full 20 Hz, so the timestamps stayed perfectly regular
#' (median dt == max dt == 0.05 s) and no time gap existed to find. The dive stayed open across all of
#' it and was reported as a single 8.9 h excursion to 37 m - of which 97.6% of samples had no depth at
#' all. Neither a maximum-duration rule nor a behavioural reference switch would have been right there;
#' both would have dressed a data-availability artefact as an ecological finding.
#'
#' Interpolating across the dark stretch would invent an excursion shape that was never measured;
#' dropping the dive outright would bias against exactly the long dives that dropouts tend to interrupt.
#' So the dive is split, each part keeps its own timing, and both are marked censored.
#' @keywords internal
#' @noRd
.diveSplitOnGaps <- function(runs, tnum, depth, max.gap) {
  if (!nrow(runs)) return(cbind(runs, n_gaps = integer(0), gap_s = numeric(0)))
  out <- list()
  for (k in seq_len(nrow(runs))) {
    i0 <- runs$start_i[k]; i1 <- runs$end_i[k]
    if (i1 <= i0) {
      out[[length(out) + 1L]] <- data.frame(start_i = i0, end_i = i1, sign = runs$sign[k],
                                            n_gaps = 0L, gap_s = 0)
      next
    }
    idx <- i0:i1
    tv <- tnum[idx]
    # (a) samples sitting inside a LONG run of absent depth are not evidence of anything
    bad <- !is.finite(depth[idx])
    drop <- rep(FALSE, length(idx))
    if (any(bad)) {
      r <- rle(bad); e <- cumsum(r$lengths); st <- e - r$lengths + 1L
      for (m in which(r$values)) {
        span <- tv[e[m]] - tv[st[m]]
        if (is.finite(span) && span > max.gap) drop[st[m]:e[m]] <- TRUE
      }
    }
    # (b) a jump in time is the same event
    brk_t <- which(diff(tv) > max.gap)
    cut_after <- rep(FALSE, length(idx)); cut_after[brk_t] <- TRUE
    seg <- cumsum(c(0L, as.integer(cut_after[-length(idx)] | drop[-1] != drop[-length(idx)])))
    keep <- !drop
    if (!any(keep)) next
    # Each surviving segment is charged only the interruptions that BOUND IT - the dropout or jump it
    # begins after and the one it ends before. Charging every segment the whole run's lost time (the
    # first version of this) would report the same seconds two or three times over.
    for (g in unique(seg[keep])) {
      w <- which(seg == g & keep)
      if (!length(w)) next
      a <- min(w); z <- max(w)
      lost <- 0; ninter <- 0L
      if (a > 1L) { lost <- lost + (tv[a] - tv[a - 1L]); ninter <- ninter + 1L }
      if (z < length(idx)) { lost <- lost + (tv[z + 1L] - tv[z]); ninter <- ninter + 1L }
      out[[length(out) + 1L]] <- data.frame(
        start_i = idx[a], end_i = idx[z], sign = runs$sign[k],
        n_gaps = ninter, gap_s = if (is.finite(lost)) lost else 0)
    }
  }
  if (!length(out)) return(cbind(runs[0, , drop = FALSE], n_gaps = integer(0), gap_s = numeric(0)))
  do.call(rbind, out)
}

#' Topographic prominence: how far a peak rises above the saddle that separates it from a higher one.
#'
#' The dive analogue of the mountaineering definition. Within one hysteresis run the animal may make a
#' partial return that does not reach the band - down to 15 m between two 50 m excursions - and the run
#' therefore never closes. Hysteresis alone reports that as ONE dive; whether it is one or two is a
#' question about the size of the intervening return, which is exactly what prominence measures.
#'
#' `.diveKeyCol()` scores every interior minimum by the prominence that splitting there would confer:
#' `min(max(left), max(right)) - z[m]`. The run is cut at the highest-scoring saddle whose score clears
#' `min.prominence`, then each half is reconsidered, so a run with several sub-peaks separates in order
#' of significance rather than left to right.
#'
#' `min.prominence` has NO derived default: `NULL` resolves to `Inf` in `.diveDeriveSettings()`, so nothing
#' is ever split unless the user opts in with a number. `thr - band` was the obvious candidate - it is
#' precisely the rise hysteresis demands to REOPEN a dive at the reference, so applying the same bar at
#' a saddle asks the consistent question. It was rejected because the DERIVED `thr` is a
#' record-resolution floor, which makes `thr - band` small enough that a sub-metre re-ascent inside a
#' deep dive splits it. Set it higher to merge W-dives into one, lower to separate more.
#' @keywords internal
#' @noRd
.diveKeyCol <- function(z, min.prominence) {
  n <- length(z)
  if (n < 3L || !is.finite(min.prominence)) return(NA_integer_)
  # Work on the FINITE subsequence and map back. A dropout inside a dive is common (see
  # .diveSplitOnGaps for the short ones this tolerates), and cummax() propagates NA, so scoring the
  # raw series would silently return no saddle at all for any run containing a single missing sample.
  keep <- which(is.finite(z))
  if (length(keep) < 3L) return(NA_integer_)
  y <- z[keep]
  m_n <- length(y)
  cmax_l <- cummax(y)
  cmax_r <- rev(cummax(rev(y)))
  best <- NA_integer_; best_score <- -Inf
  for (m in 2:(m_n - 1L)) {
    if (!(y[m] <= y[m - 1L] && y[m] <= y[m + 1L])) next          # not a local minimum
    score <- min(cmax_l[m], cmax_r[m]) - y[m]
    if (is.finite(score) && score > best_score) { best_score <- score; best <- m }
  }
  if (!is.finite(best_score) || best_score < min.prominence) NA_integer_ else keep[best]
}

#' Split runs wherever an interior saddle is deep enough to make two dives out of one.
#' @keywords internal
#' @noRd
.diveSplitOnProminence <- function(runs, resid, min.prominence, max.splits = 64L) {
  if (!nrow(runs) || !is.finite(min.prominence) || min.prominence <= 0) return(runs)
  out <- list()
  for (k in seq_len(nrow(runs))) {
    row <- runs[k, , drop = FALSE]
    pending <- list(c(row$start_i, row$end_i)); done <- list(); guard <- 0L
    while (length(pending) && guard < max.splits) {
      seg <- pending[[1]]; pending <- pending[-1]
      z <- row$sign * resid[seg[1]:seg[2]]
      m <- .diveKeyCol(z, min.prominence)
      if (is.na(m)) { done[[length(done) + 1L]] <- seg; next }
      cut <- seg[1] + m - 1L                                     # the saddle sample itself
      guard <- guard + 1L
      pending <- c(pending, list(c(seg[1], cut), c(cut + 1L, seg[2])))
    }
    done <- c(done, pending)                                     # anything left when the guard tripped
    ord <- order(vapply(done, `[`, numeric(1), 1))
    for (seg in done[ord]) {
      r2 <- row; r2$start_i <- seg[1]; r2$end_i <- seg[2]
      out[[length(out) + 1L]] <- r2
    }
  }
  do.call(rbind, out)
}

#' Prominence of ONE dive: its peak above the higher of the two cols that bound it.
#'
#' For an isolated dive the bounding cols sit at the hysteresis band, so prominence is close to
#' amplitude minus the band - genuinely different from amplitude, which is measured from the reference.
#' For a dive carved out of a W by `.diveSplitOnProminence()` one col is the saddle, and the difference
#' is the whole point: amplitude says how deep it went, prominence says how much of that was its own.
#' @keywords internal
#' @noRd
.diveProminenceOf <- function(z) {
  z <- z[is.finite(z)]
  if (!length(z)) return(NA_real_)
  max(z) - max(z[1], z[length(z)])
}

#' Apply the prominence and duration criteria, and flag boundary truncation.
#' @keywords internal
#' @noRd
.diveScreenRuns <- function(runs, resid, tnum, min.amplitude, min.duration, n_total) {
  if (!nrow(runs)) return(cbind(runs, amplitude = numeric(0), duration_s = numeric(0),
                                truncated_start = logical(0), truncated_end = logical(0)))
  amp <- vapply(seq_len(nrow(runs)), function(k) {
    z <- runs$sign[k] * resid[runs$start_i[k]:runs$end_i[k]]
    z <- z[is.finite(z)]
    if (!length(z)) NA_real_ else max(z)
  }, numeric(1))
  dur <- tnum[runs$end_i] - tnum[runs$start_i]
  runs$amplitude <- amp
  runs$duration_s <- dur
  runs$truncated_start <- runs$start_i == 1L
  runs$truncated_end   <- runs$end_i == n_total
  # The amplitude screen is NOT redundant, though it looks it: a run straight from .diveRuns() always
  # clears depth.threshold, but the FRAGMENTS that .diveSplitOnGaps() and .diveSplitOnProminence()
  # leave behind need not. A 20 m dive cut by a dropout and resuming at 4 m is still one run and still
  # above the band; it is not a 20 m dive. Removing this screen on the grounds that it "could never
  # fire" broke exactly that case, and the suite caught it.
  keep <- is.finite(amp) & amp >= min.amplitude & is.finite(dur) & dur >= min.duration
  runs[keep, , drop = FALSE]
}


#######################################################################################################
# Driver internals ####################################################################################
#######################################################################################################

#' Cheap first pass over one deployment: everything the DERIVED settings need, and nothing else.
#' @keywords internal
#' @noRd
.diveScanOne <- function(x, id.col, datetime.col, depth.col, fallback_id) {
  id <- as.character(.getMeta(x)$id %||% fallback_id)
  out <- list(id = id, usable = FALSE, n = nrow(x))
  if (!all(c(datetime.col, depth.col) %in% names(x))) return(out)
  tnum <- .asTimeSeconds(x[[datetime.col]])
  d <- .asNumericSafe(x[[depth.col]])
  if (is.null(tnum) || !any(is.finite(d)) || sum(is.finite(tnum)) < 3L) return(out)

  dt <- stats::median(diff(tnum[is.finite(tnum)]), na.rm = TRUE)
  # noise of the series ACTUALLY STORED, via second differences (Rice 1984; Gasser et al. 1986).
  # Var(2nd diff) = 6 sigma^2 for an iid residual; mad() is already sd-consistent. Reported, never
  # gated on: the stored series may be smoothed, which biases this LOW, so a floor built on it
  # would fail open.
  fin <- d[is.finite(d)]
  noise <- if (length(fin) > 3L) stats::mad(diff(fin, differences = 2)) / sqrt(6) else NA_real_
  quantum <- .diveQuantum(fin)

  # zero-offset provenance: the honest answer to "how far from zero is this record's zero"
  pr <- Filter(function(r) identical(r$step, "depth_drift"), .getMeta(x)$processing)
  zoc <- if (length(pr)) pr[[length(pr)]] else NULL
  bin_s <- .diveDepthBin(.getMeta(x))

  utils::modifyList(out, list(
    usable = TRUE, tnum = NULL, dt = dt, noise = noise, quantum = quantum,
    depth_range = range(fin), depth_q = stats::quantile(fin, c(.5, .75, .9, .95), names = FALSE),
    zoc_status = as.character(zoc$status %||% NA_character_),
    zoc_residual = suppressWarnings(as.numeric(zoc$outcome$residual_m %||% NA_real_)),
    depth_bin = bin_s))
}

#' The depth channel's own quantum, in metres: the finest step it can actually express.
#'
#' Second differences measure the noise of a series that HAS noise. A depth channel written as a clean
#' lattice - no dither, every value an exact multiple of the transducer's least significant bit - has
#' second differences that are mostly exactly zero, so `mad()` returns 0 and the record is pronounced
#' perfect. It is not: it is a staircase, and a staircase is the harder case for any derivative, because
#' the error is deterministic rather than averaging away. The quantum is what says so.
#'
#' On a lattice the smallest gap between occupied levels IS the quantum. On a dithered or floating-point
#' channel adjacent levels are arbitrarily close, the estimate collapses towards zero, and the noise
#' measured from second differences takes over - which is the right division of labour, since that is
#' exactly the regime second differences are good for.
#'
#' Two guards, because the smallest gap between distinct values is only the quantum when the values are
#' actually ON a lattice. A square test pulse holds two depths, 0 m and 25 m, and its smallest gap is
#' 25 m - which, taken at face value, told the phase rule the depth channel could not resolve anything
#' finer than the dive itself. So: enough occupied levels to see a lattice at all, and every gap an
#' integer multiple of the smallest. Anything else abstains and lets the noise estimate answer.
#' @keywords internal
#' @noRd
.diveQuantum <- function(z, max.n = 1e5L, min.levels = 10L) {
  z <- z[is.finite(z)]
  if (length(z) < 3L) return(NA_real_)
  if (length(z) > max.n) z <- z[seq(1L, length(z), length.out = max.n)]
  u <- sort(unique(z))
  if (length(u) < min.levels) return(NA_real_)
  g <- diff(u)
  q <- min(g)
  if (!is.finite(q) || q <= 0) return(NA_real_)
  r <- g / q
  if (!all(abs(r - round(r)) < 0.01)) return(NA_real_)   # not a lattice: let mad() answer
  q
}

#' The boxcar that actually reached the STORED depth channel, in seconds (NA when none did).
#'
#' `smoothingControl(depth = )` does NOT: since nautilus stopped overwriting depth with the smoothed
#' series it sets only the local-regression window for vertical velocity. What DOES reach depth
#' is `processTagData(downsample.to = )`, which mean-aggregates every numeric channel into bins - and
#' bin-averaging IS a boxcar. Deriving either the duration floor or the attenuation from the smoothing
#' window therefore charged a filter that was never applied, at ten to two hundred times its real width.
#'
#' Read from the two sampling rates rather than from `downsample.to`, because downsampling is SKIPPED
#' when the target meets or exceeds the native rate - the requested value is not evidence that any
#' aggregation happened, whereas a processed rate below the original is.
#' @keywords internal
#' @noRd
.diveDepthBin <- function(meta) {
  s <- meta$sensors
  hz_in  <- suppressWarnings(as.numeric(s$sampling_hz_original  %||% NA))
  hz_out <- suppressWarnings(as.numeric(s$sampling_hz_processed %||% NA))
  if (is.finite(hz_in) && is.finite(hz_out) && hz_out > 0 && hz_out < hz_in) 1 / hz_out else NA_real_
}

#' Derive the settings the user did not supply, ONCE across the cohort, and teach the derivation.
#' @keywords internal
#' @noRd
.diveDeriveSettings <- function(scans, control, lvl) {
  resid <- vapply(scans, function(z) z$zoc_residual %||% NA_real_, numeric(1))
  noise <- vapply(scans, function(z) z$noise %||% NA_real_, numeric(1))
  dts   <- vapply(scans, function(z) z$dt %||% NA_real_, numeric(1))
  bins  <- vapply(scans, function(z) z$depth_bin %||% NA_real_, numeric(1))
  zst   <- vapply(scans, function(z) z$zoc_status %||% NA_character_, character(1))

  r_max <- suppressWarnings(max(resid, na.rm = TRUE)); if (!is.finite(r_max)) r_max <- NA_real_
  n_med <- suppressWarnings(stats::median(noise, na.rm = TRUE)); if (!is.finite(n_med)) n_med <- NA_real_
  dt_med <- suppressWarnings(stats::median(dts, na.rm = TRUE)); if (!is.finite(dt_med)) dt_med <- 1

  # THRESHOLD first, then the band FROM it. The band answers "has the animal returned?", which is a
  # question about the scale of the dive, not only about how uncertain the zero is. Deriving it from the
  # ZOC residual alone gave 0.75 m on a real record, and an animal oscillating to ~2 m never re-entered
  # it: one plunge plus 1,700 s of shallow oscillation was reported as a SINGLE 2,016 s dive. Scaling
  # with the threshold closes those, while the residual term keeps the band above the zero's own noise.
  thr_src <- if (is.null(control$depth.threshold)) "derived floor" else "user"
  thr <- control$depth.threshold %||% max(3 * (if (is.na(r_max)) 0.34 else r_max), 1.0)
  band <- control$surface.band %||% max(2 * (if (is.na(r_max)) 0.25 else r_max), thr / 10, 0.5)
  if (band >= thr) band <- thr / 2                       # keep hysteresis meaningful after derivation
  # NOT derived. Splitting a W-shaped excursion into two dives is an interpretive act, and the same
  # argument that governs long dives governs this one: a single deep excursion with a partial ascent in
  # the middle may be exactly what the animal did, and cutting it in two is worse than reporting it
  # whole. Measured on 52 real deployments, deriving this as `thr - band` split 6,512 dives into 11,658
  # (+79%) - because the DERIVED threshold is a record-resolution floor, so `thr - band` can be ~0.5 m,
  # and a 0.5 m re-ascent inside a 50 m dive is not a second dive. So: opt in, with a number you chose.
  amp_min <- control$min.amplitude %||% (thr - band)
  prom <- control$min.prominence %||% Inf

  bin_max <- suppressWarnings(max(bins, na.rm = TRUE)); if (!is.finite(bin_max)) bin_max <- 0
  dur_src <- if (is.null(control$min.duration)) "derived" else "user"
  dur <- control$min.duration %||% max(4 * bin_max, 4 * dt_med, 10)

  gap <- control$max.gap %||% max(60, 10 * dt_med)
  wig <- control$wiggle.amplitude %||% max(0.5, 3 * (if (is.na(n_med)) 0.1 else n_med))

  # The two time scales of the phase rule, both in SECONDS and both derived once for the cohort so that
  # phase structure stays comparable between deployments sampled at different rates.
  #   phase.window       - over what span the vertical rate is measured. A MEASUREMENT scale: it sets
  #                        the slope's standard error (sigma * sqrt(12/N) / W), so it is floored at
  #                        three samples and otherwise at 5 s, which is short against any dive limb and
  #                        long against the depth channel's own noise.
  #   min.phase.duration - how long the animal must have stopped transiting for the phase to have ended.
  #                        A BEHAVIOURAL scale, derived as twice the window because that is the shortest
  #                        span over which two windowed estimates are independent.
  pwin_src <- if (is.null(control$phase.window)) "derived" else "user"
  pwin <- control$phase.window %||% max(5, 3 * dt_med)
  phold_src <- if (is.null(control$min.phase.duration)) "derived" else "user"
  phold <- control$min.phase.duration %||% (2 * pwin)

  # reference resolution: "auto" needs the ZOC provenance AND evidence the animal visits the band
  # The THRESHOLD is cohort-wide so dive counts stay comparable. The REFERENCE is not: whether a
  # record's zero can be trusted is a property of THAT deployment's zero-offset correction. Deciding it
  # once for the cohort gave a deployment whose ZOC abstained (surface sitting at +1.1 m) a single dive
  # spanning its whole record, because it never returns to a 0-referenced band.
  ref_note <- ""
  ref <- control$reference
  if (identical(ref, "auto")) {
    ok <- zst %in% c("applied", "applied_with_gaps", "constant_offset")
    ok[is.na(ok)] <- FALSE
    ref <- "per-deployment"
    ref_note <- if (!any(ok)) "baseline (auto: ZOC abstained or absent on every deployment)"
                else sprintf("per deployment (auto: ZOC anchored on %d of %d; surface also needs %.2f%% of samples within the band)",
                             sum(ok), length(ok), 100 * control$min.surface.occupancy)
  } else {
    ref_note <- sprintf("%s (user)", ref)
    if (identical(ref, "surface") && !any(zst %in% c("applied", "applied_with_gaps", "constant_offset"), na.rm = TRUE)) {
      msg <- c("{.arg reference = \"surface\"} was requested but the zero-offset correction did not anchor on any deployment.",
               "i" = "Depths are not referenced to a known zero, so a surface threshold may be meaningless. Consider {.code reference = \"baseline\"}.")
      if (identical(control$require.zoc, "error")) .abort(msg)
      else if (identical(control$require.zoc, "warn")) cli::cli_warn(msg)
    }
  }

  # No logging here any more. The caller renders one "Detection settings" block from these values, so
  # every setting is reported in one place instead of being narrated as it happens to be computed.
  list(reference = ref, reference_note = ref_note,
       depth.threshold = thr, surface.band = band, min.prominence = prom, min.duration = dur,
       min.amplitude = amp_min, max.gap = gap, wiggle.amplitude = wig, threshold_source = thr_src, duration_source = dur_src,
       phase.window = pwin, phase_window_source = pwin_src,
       min.phase.duration = phold, phase_duration_source = phold_src,
       noise = n_med, zoc_residual = r_max, depth_bin = bin_max, dt = dt_med,
       n_anchored = if (identical(control$reference, "auto")) sum(zst %in% c("applied", "applied_with_gaps", "constant_offset"), na.rm = TRUE) else NA_integer_,
       band_source = if (is.null(control$surface.band)) "derived" else "user",
       amplitude_source = if (is.null(control$min.amplitude)) "derived" else "user",
       gap_source = if (is.null(control$max.gap)) "derived" else "user",
       prominence_source = if (is.null(control$min.prominence)) "derived" else "user")
}

#' Detect dives in ONE deployment. Returns the three per-sample columns plus a status.
#' @keywords internal
#' @noRd
.detectDivesOne <- function(x, scan, settings, control, datetime.col, depth.col, lvl, id) {
  n <- nrow(x)
  empty <- list(dive_id = rep(0L, n),
                dive_phase = factor(rep("inter_dive", n),
                                    levels = c("descent", "bottom", "ascent", "inter_dive")),
                baseline = rep(NA_real_, n), n_dives = 0L,
                reference = settings$reference, status = "abstained_no_depth",
                occupancy = NA_real_, zoc_anchored = NA, risk = NULL, phases = NULL)
  if (!isTRUE(scan$usable)) return(empty)

  tnum <- .asTimeSeconds(x[[datetime.col]])
  d <- .asNumericSafe(x[[depth.col]])

  # resolve THIS deployment's reference (the cohort-level value may be "per-deployment").
  # TWO conditions, not one. A zero that is anchored but never RETURNED TO cannot referee a surface
  # threshold: the animal has to visit the band for "not diving" to mean anything there. An anchored
  # ZOC on a record that never comes shallow otherwise yields one dive spanning the whole deployment.
  ref <- settings$reference
  occ <- NA_real_; auto_zoc <- NA
  if (identical(ref, "per-deployment")) {
    zoc_ok <- isTRUE(scan$zoc_status %in% c("applied", "applied_with_gaps", "constant_offset"))
    fin <- d[is.finite(d)]
    occ <- if (length(fin)) mean(abs(fin) <= settings$surface.band) else 0
    band_ok <- is.finite(occ) && occ >= control$min.surface.occupancy
    ref <- if (zoc_ok && band_ok) "surface" else "baseline"
    auto_zoc <- zoc_ok
  }
  b <- if (identical(ref, "surface")) rep(0, n)
       else .diveBaseline(d, tnum, control, control$direction)
  resid <- d - b

  # The baseline estimator can sit in its own failing regime. Reported back rather than warned about
  # here: one warning per deployment buries a large cohort, and R keeps only the first 50 warnings, so
  # on a 51-deployment run the tail is dropped outright. The caller groups them by kind.
  risk <- if (identical(ref, "baseline")) .diveBaselineRisk(d, b, settings$depth.threshold, control, tnum)
          else NULL

  signs <- switch(control$direction, down = 1, up = -1, both = c(1, -1))
  runs <- do.call(rbind, lapply(signs, function(s)
    .diveRuns(resid, tnum, settings$depth.threshold, settings$surface.band, sign = s)))
  if (is.null(runs) || !nrow(runs)) {
    e <- empty; e$baseline <- b; e$reference <- ref; e$status <- "applied_no_dives"
    e$occupancy <- occ; e$zoc_anchored <- auto_zoc; e$risk <- risk; return(e)
  }
  runs <- .diveSplitOnGaps(runs, tnum, d, settings$max.gap)
  runs <- .diveSplitOnProminence(runs, resid, settings$min.prominence)
  runs <- .diveScreenRuns(runs, resid, tnum, settings$min.amplitude, settings$min.duration, n)
  if (!nrow(runs)) { e <- empty; e$baseline <- b; e$reference <- ref; e$status <- "applied_no_dives"
                     e$occupancy <- occ; e$zoc_anchored <- auto_zoc; e$risk <- risk; return(e) }
  runs <- runs[order(runs$start_i), , drop = FALSE]

  dive_id <- rep(0L, n)
  phase <- rep("inter_dive", n)
  # The depth uncertainty the phase rule budgets for is the WORSE of the two things that limit a
  # derivative: the noise of the stored series, and its quantum. A dither-free lattice has the first at
  # zero and the second at the transducer's step, and taking the maximum is what stops the rule
  # believing a staircase is a perfect measurement.
  nzc <- c(scan$noise %||% NA_real_, (scan$quantum %||% NA_real_) / sqrt(12))
  nzc <- nzc[is.finite(nzc)]                             # max(na.rm=TRUE) of all-NA is -Inf AND warns
  nz <- if (length(nzc)) max(nzc) else (settings$noise %||% NA_real_)

  # THIS deployment's sampling interval, never the cohort's. The window is a span in SECONDS and has to
  # be converted to samples on the record it is applied to: fed the cohort median, a 20 Hz deployment
  # sharing a call with two 1 Hz ones was measured over a 20x wider span and returned a different phase
  # structure than the same deployment analysed alone. The cohort median is right for DERIVING the
  # settings, so dive counts stay comparable; it is wrong for interpreting them on one record.
  dt_dep <- scan$dt %||% NA_real_
  if (!is.finite(dt_dep) || dt_dep <= 0) dt_dep <- settings$dt
  # Per-dive limb diagnosis, kept so the caller can tell a V-dive (no bottom, correct) from a limb the
  # detector never saw (no ascent, a defect). Truncated dives are excluded from that judgement: a dive
  # the record cut short legitimately lacks a limb.
  lim <- vector("list", nrow(runs))
  for (k in seq_len(nrow(runs))) {
    idx <- runs$start_i[k]:runs$end_i[k]
    dive_id[idx] <- k
    pk <- .divePhases(resid[idx] * runs$sign[k], tnum[idx], control, settings, noise = nz,
                      dt = dt_dep)
    phase[idx] <- pk$phase
    lim[[k]] <- c(pk[c("descent_established", "ascent_established", "bottom_refined")],
                  list(truncated = isTRUE(runs$truncated_start[k]) || isTRUE(runs$truncated_end[k]),
                       structure = .divePhaseCode(pk$phase)))
  }
  list(dive_id = dive_id,
       dive_phase = factor(phase, levels = c("descent", "bottom", "ascent", "inter_dive")),
       baseline = b, n_dives = nrow(runs),
       reference = ref, status = "applied",
       occupancy = occ, zoc_anchored = auto_zoc, risk = risk,
       phases = .divePhaseTally(lim))
}

#' The D/B/A shorthand for one dive's realised phase structure ("X" when it has none).
#' @keywords internal
#' @noRd
.divePhaseCode <- function(ph) {
  code <- paste0(if (any(ph == "descent")) "D" else "",
                 if (any(ph == "bottom"))  "B" else "",
                 if (any(ph == "ascent"))  "A" else "")
  if (nzchar(code)) code else "X"
}

#' Reduce one deployment's per-dive limb diagnoses to the counts the warning and the report need.
#' @keywords internal
#' @noRd
.divePhaseTally <- function(lim) {
  if (!length(lim)) return(list(n = 0L, n_judged = 0L, no_descent = 0L, no_ascent = 0L,
                                n_bottom_refined = 0L, structures = character(0)))
  # A dive is judged only when the rule was in a position to answer: not cut short by the record, and
  # carrying some vertical variation to find limbs in. NA from `.divePhases()` means "no answer", which
  # is not the same as "no limb" and must not be counted as one.
  skip <- vapply(lim, function(z) isTRUE(z$truncated) ||
                   is.na(z$descent_established) || is.na(z$ascent_established), logical(1))
  jd <- lim[!skip]
  list(n = length(lim), n_judged = length(jd),
       no_descent = sum(vapply(jd, function(z) !isTRUE(z$descent_established), logical(1))),
       no_ascent  = sum(vapply(jd, function(z) !isTRUE(z$ascent_established),  logical(1))),
       n_bottom_refined = sum(vapply(lim, function(z) isTRUE(z$bottom_refined), logical(1))),
       structures = vapply(lim, function(z) as.character(z$structure), character(1)))
}

# Noise-deadband vertical path: commit an extremum only after a resolved reversal. Include endpoints
# rather than summing raw sample differences, which accumulates jitter as sampling rate rises.
# Averaging forward and reverse walks makes the endpoint treatment exactly time-reversal symmetric.
.diveResolvedMovement <- function(z, resolution) {
  if (length(z) < 2L || any(!is.finite(z))) return(c(net = NA_real_, path = NA_real_))
  resolution <- max(resolution, .Machine$double.eps)
  net <- abs(z[length(z)] - z[1L])
  if (diff(range(z)) <= resolution) return(c(net = net, path = 0))
  walk <- function(v) {
    last <- extreme <- low <- high <- v[1L]; direction <- 0L; path <- 0
    for (i in seq.int(2L, length(v))) {
      if (direction == 0L) {
        low <- min(low, v[i]); high <- max(high, v[i])
        if (v[i] - low >= resolution) {
          path <- abs(low - last); last <- low; extreme <- v[i]; direction <- 1L
        } else if (high - v[i] >= resolution) {
          path <- abs(high - last); last <- high; extreme <- v[i]; direction <- -1L
        }
      } else if (direction * (v[i] - extreme) >= 0) {
        extreme <- v[i]
      } else if (abs(v[i] - extreme) >= resolution) {
        path <- path + abs(extreme - last)
        last <- extreme; extreme <- v[i]; direction <- -direction
      }
    }
    path + abs(extreme - last) + abs(v[length(v)] - extreme)
  }
  c(net = net, path = max(net, (walk(z) + walk(rev(z))) / 2))
}

# Validate the interval proposed by the independent transit limbs. If net movement dominates the
# resolved path, advance the directional limb to the extremum's resolution band, then reassess.
# This preserves a real plateau after a slow approach instead of rejecting the entire bottom.
.diveValidateBottom <- function(z, tnum, first, last, window, resolution, max.directionality) {
  out <- list(first = first, last = last, refined = FALSE)
  if (is.null(max.directionality) || first >= last || any(!is.finite(z)) ||
      any(!is.finite(tnum)) || any(diff(tnum) <= 0)) return(out)
  smooth <- .diveShapeSmooth(z, tnum - tnum[1L], window)
  movement <- .diveResolvedMovement(smooth[first:last], resolution)
  directional <- function(m) m[["net"]] > resolution && m[["path"]] > 0 &&
                             m[["net"]] / m[["path"]] > max.directionality
  if (!directional(movement)) return(out)
  near <- which(smooth[first:last] >= max(smooth[first:last]) - resolution) + first - 1L
  if (smooth[last] > smooth[first]) out$first <- near[1L]
  else                            out$last <- near[length(near)]
  out$refined <- TRUE
  if (out$first < out$last &&
      directional(.diveResolvedMovement(smooth[out$first:out$last], resolution))) {
    # No supported residence remains. Meet at the apex, without changing the dive's boundaries.
    out$first <- out$last <- which.max(z)
  }
  out
}

#' Start of EVERY run where `ok` holds continuously for at least `hold_s` seconds.
#'
#' The span is measured from the real timestamps, never from a sample count. A run length in samples is
#' a statement about the recorder; a run length in seconds is a statement about the animal, and only the
#' second is comparable between a 1 Hz and a 20 Hz deployment of the same rule.
#'
#' All of them, not the first: a pause is only a candidate for the end of a limb, and which candidate is
#' the real one is a question the caller answers with the depth the animal had reached by then.
#' @keywords internal
#' @noRd
.diveHoldStarts <- function(ok, tv, hold_s) {
  if (!length(ok) || !any(ok)) return(integer(0))
  r <- rle(ok); e <- cumsum(r$lengths); st <- e - r$lengths + 1L
  w <- which(r$values)
  if (!length(w)) return(integer(0))
  keep <- vapply(w, function(j) {
    span <- tv[e[j]] - tv[st[j]]
    is.finite(span) && span >= hold_s
  }, logical(1))
  st[w[keep]]
}

#' @keywords internal
#' @noRd
.diveFirstHold <- function(ok, tv, hold_s) {
  h <- .diveHoldStarts(ok, tv, hold_s)
  if (!length(h)) NA_integer_ else h[1]
}

#' Where the OPENING limb of one dive ends: the descent, or - fed a time-reversed dive - the ascent.
#'
#' One routine serves both limbs. The ascent of a dive is the descent of the same dive played backwards,
#' so reversing the series and negating the slope turns one problem into the other, and symmetry stops
#' being something to remember and starts being something the code cannot get wrong. The previous rule
#' had a fallback on the descent branch and none on the ascent, which is why ascent could be empty in
#' every dive of every deployment while descent looked fine.
#'
#' `established` and `resolved` are kept apart because they mean different things:
#' \itemize{
#'   \item not `established` - the slope never once exceeded the criterion in the descending direction.
#'     The limb was never seen, and nothing is labelled. This is detection FAILING, and it is counted.
#'   \item `established` but not `resolved` - the animal descended and never sustainably stopped. The
#'     limb runs to the apex and the bottom is empty. This is a V-dive, and it is the CORRECT answer,
#'     not a fallback.
#' }
#' Collapsing the two - as a bare fallback does - makes a broken detector indistinguishable from a
#' pointed dive profile.
#'
#' @section A pause is a candidate, not a verdict:
#' A rate criterion alone cannot say which pause ended the limb, because `crit` is a fraction of a
#' quantile taken over the whole limb, so the FAST part of a limb sets the bar for the SLOW part of the
#' same limb. Taking the first sustained pause therefore ended the descent wherever the animal happened
#' to hesitate - and on a real 1414 m dive it ended the descent after 58 s at 9.7 m, leaving a
#' continuous 0.76 m/s plunge from 170 m to 1018 m labelled `bottom`. Across 52 deployments the bottom
#' phase spanned a median of 81% of its dive's depth range: not a bottom at all.
#'
#' So the pause must also be an ARRIVAL. Every sustained pause is a candidate, and the first one at
#' which the animal is already within `tol` of this limb's deepest point is the boundary. A hesitation
#' 1400 m short of the apex is not an arrival and the search continues; a pause at the working depth is.
#'
#' This is what bounds the bottom in DEPTH, and it is deliberately the same tolerance that
#' `phase.method = "prop.depth"` uses to define its bottom outright. The two rules are then nested
#' rather than unrelated: the geometric rule asks only "is this sample near the deepest point?", and the
#' rate rule asks that AND "has the animal stopped transiting?". A V-dive still produces no qualifying
#' pause at all, so it still gets no bottom - which is the property that separates them.
#' @param z The limb's depth (signed so that positive is away from the reference), for the arrival test.
#' @param tol_frac Arrival tolerance, as a fraction of the depth this limb covered.
#' @keywords internal
#' @noRd
.diveLimbEnd <- function(s, z, tnum, i_peak, crit, hold_s, begin_s = 0, tol_frac = 0.2) {
  # The apex IS the first sample: whatever transit reached this depth happened before the dive's own
  # boundary, so there is nothing here to resolve. NA, not FALSE - this says where the boundary fell,
  # not whether the rule works.
  if (!is.finite(i_peak) || i_peak < 2L)
    return(list(end = 0L, established = NA, resolved = FALSE))
  idx <- seq_len(i_peak)
  # The limb must be seen for `begin_s` - one independent windowed estimate - not for one sample. A
  # single crossing is something a Gaussian slope does routinely: on a flat noisy record a descent came
  # out "established" in 99% of draws at a one-sample test, and `established` is exactly what
  # .warnDivePhases() reads to decide whether a limb was ever there.
  b0 <- .diveFirstHold(is.finite(s[idx]) & s[idx] > crit, tnum[idx], begin_s)
  if (is.na(b0)) return(list(end = 0L, established = FALSE, resolved = FALSE))
  tail_idx <- idx[idx > b0]
  if (!length(tail_idx)) return(list(end = i_peak, established = TRUE, resolved = FALSE))

  # the arrival band, measured against how far THIS limb travelled rather than against absolute depth,
  # so it means the same thing on a 4 m dive and a 1400 m one
  zp <- z[i_peak]
  base <- suppressWarnings(min(z[idx], na.rm = TRUE))
  amp <- if (is.finite(zp) && is.finite(base)) zp - base else NA_real_
  tol <- if (is.finite(amp) && amp > 0) tol_frac * amp else Inf

  cand <- .diveHoldStarts(is.finite(s[tail_idx]) & s[tail_idx] <= crit, tnum[tail_idx], hold_s)
  for (k in cand) {
    ci <- tail_idx[k]
    if (is.finite(z[ci]) && (zp - z[ci]) <= tol)
      return(list(end = ci - 1L, established = TRUE, resolved = TRUE))
  }
  # No pause at arrival depth: the animal reached the apex without ever settling. The limb runs to the
  # apex and the bottom stays empty - a V-dive, and the correct answer rather than a fallback.
  list(end = i_peak, established = TRUE, resolved = FALSE)
}

#' Split one dive into descent / bottom / ascent.
#'
#' @section The two rules:
#' `"vertical.rate"` estimates a behavioural state: is the animal still transiting? `"prop.depth"`
#' partitions the geometry: is this sample near the deepest point? Only the first can return an EMPTY
#' bottom phase, and a V-shaped dive has no bottom phase. `"prop.depth"` labels exactly
#' `1 - bottom.prop` of every dive as bottom whatever its shape - 20% at the default, on a profile with
#' no bottom at all - because the samples nearest the single deepest point always satisfy the criterion.
#'
#' @section What the rate rule measures, and against what:
#' Three properties, each fixing a measured failure of the sample-count rule that preceded it:
#' \itemize{
#'   \item The rate is a least-squares slope over `phase.window` SECONDS (`.depthRate()`), not a
#'     one-sample difference. A one-sample difference of a quantised depth channel has a noise floor of
#'     one quantum per sampling interval, which grows with sampling rate.
#'   \item The criterion is PER LIMB. `crit` is a fraction of that limb's own `rate.quantile` quantile,
#'     taken over the descending side for the descent and the ascending side for the ascent. Pooling the
#'     two - the previous behaviour - lets the faster limb set the bar for the slower one: on a
#'     fast-descent/slow-ascent dive the pooled criterion landed at 1.4x the true ascent rate at every
#'     sampling rate tested and with no quantisation at all, so ascent was never labelled. That is a
#'     threshold-design failure, and no amount of smoothing touches it.
#'   \item A boundary must hold for `min.phase.duration` SECONDS. The old rule required 5% of the dive's
#'     SAMPLE COUNT, so the bar was set by the length of the enclosing dive rather than by the
#'     transition: on a 596 s dive at 20 Hz it demanded a 596-sample run where the longest real one was
#'     six, and recall fell off a cliff - exactly 0 below 5% of the dive, exactly 1 above 6%.
#' }
#' A floor of three times the slope's own standard error keeps `crit` above the noise when a limb's
#' quantile is degenerate, so the rule never chases the instrument.
#'
#' @param z Excursion residual, already signed so that positive is AWAY from the reference.
#' @param settings Resolved detection settings, for `phase.window`, `min.phase.duration` and the noise.
#' @param noise Per-deployment depth noise, in metres; falls back to the cohort value.
#' @return A list with `phase` (character) and the per-dive diagnosis of each limb.
#' @keywords internal
#' @noRd
.divePhases <- function(z, tnum, control, settings = NULL, noise = NA_real_, dt = NULL) {
  m <- length(z)
  out <- function(ph, descent = NA, ascent = NA, bottom_refined = FALSE)
    list(phase = ph, descent_established = descent, ascent_established = ascent,
         bottom_refined = bottom_refined)
  if (m < 3L) return(out(rep("bottom", m)))
  # No vertical variation inside the dive at all - a square pulse whose transitions fell between the
  # boundary samples. There are no limbs to find, and reporting "no descent was resolved" would describe
  # where the boundaries fell rather than anything about the phase rule. NA, so the tally abstains.
  # Ahead of the method dispatch, because it is true of either rule.
  rng <- suppressWarnings(diff(range(z, na.rm = TRUE)))
  if (!is.finite(rng) || rng <= 0) return(out(rep("bottom", m)))

  if (identical(control$phase.method, "prop.depth")) {
    peak <- suppressWarnings(max(z, na.rm = TRUE))
    if (!is.finite(peak) || peak <= 0) return(out(rep("bottom", m)))
    deep <- which(z >= control$bottom.prop * peak)
    if (!length(deep)) return(out(rep("bottom", m)))
    ph <- rep("bottom", m)
    if (min(deep) > 1L) ph[seq_len(min(deep) - 1L)] <- "descent"
    if (max(deep) < m)  ph[(max(deep) + 1L):m] <- "ascent"
    # NA, not TRUE/FALSE. "Was this limb seen?" is a question a DETECTOR answers; this rule partitions
    # geometry and detects nothing, so it has no opinion to report. Answering it structurally also
    # answered it wrongly: a dive whose hysteresis threshold already exceeds `bottom.prop` of its own
    # amplitude - any shallow dive, since the threshold is absolute and the proportion is relative -
    # starts with its first sample already "deep", so descent came out FALSE by construction and every
    # such cohort drew a warning whose suggested remedy names arguments this rule does not use.
    return(out(ph))
  }

  if (is.null(dt) || !is.finite(dt) || dt <= 0) {
    dt <- suppressWarnings(stats::median(diff(tnum), na.rm = TRUE))
    if (!is.finite(dt) || dt <= 0) dt <- 1
  }
  dur <- suppressWarnings(diff(range(tnum, na.rm = TRUE)))
  if (!is.finite(dur) || dur <= 0) return(out(rep("bottom", m)))

  # Both scales are capped by the dive's own duration, because neither question can be asked of a span
  # longer than the dive: a window wider than the profile measures the profile, and a hold longer than a
  # quarter of the dive can never be met. The cap binds only on short dives; it is not the primary scale.
  w_win  <- max(min(settings$phase.window %||% max(5, 3 * dt), dur / 8), 3 * dt)
  w_hold <- max(min(settings$min.phase.duration %||% (2 * w_win), dur / 4), 2 * dt)

  i_peak <- which.max(z)
  pre  <- seq_len(i_peak)
  post <- if (i_peak < m) (i_peak + 1L):m else integer(0)

  # Standard error of a least-squares slope over W seconds at interval dt: sigma * sqrt(12/N) / W with
  # N = W/dt, i.e. proportional to W^-1.5. Analytic, so the window that would deliver a wanted precision
  # can be solved for rather than searched.
  sd_of <- function(W) if (is.finite(noise) && noise > 0) noise * sqrt(12 * dt) / W^1.5 else 0

  # The rate scale each limb is judged against is a quantile of that limb's rate WHILE MOVING - the
  # slopes that clear the channel's own noise - not a quantile of the whole side. A dive that spends
  # nine tenths of its time on the bottom puts nine tenths of the side's samples at zero, and a plain
  # quantile then returns the bottom's noise rather than the animal's transit rate: measured on a
  # benthic profile, the ascent criterion collapsed to one standard error, no hold could ever be met,
  # and the ascent label spread backwards across the entire bottom (precision 0.05).
  qmov <- function(v, floor_) {
    v <- v[is.finite(v) & v > floor_]
    if (!length(v)) return(NA_real_)
    suppressWarnings(stats::quantile(v, control$rate.quantile, na.rm = TRUE, names = FALSE))
  }
  limb_rates <- function(sv, floor_) c(qmov(sv[pre], floor_), qmov(-sv[post], floor_))

  s <- .depthRate(z, tnum, w_win, dt = dt)
  if (!any(is.finite(s))) return(out(rep("bottom", m)))

  # WIDEN THE WINDOW RATHER THAN RAISE THE BAR. When the depth channel is coarse or slow relative to the
  # animal, the slope's own noise can rival the rate being tested - measured on a 100 m dive logged at
  # 1 m resolution, where the noise floor reached 80% of the true descent rate. Raising `crit` to clear
  # that noise is the wrong response: it discards the limbs it was meant to protect, which is how a
  # 12 m dive lost a quarter of both transits. Widening is the right one, because the slope's error
  # falls as W^-1.5 while the boundary blurs only as W. The target is a criterion three times its own
  # standard error; the slower limb sets it, since it is the one at risk; and the dive's own duration
  # caps it. Fixed point in one step - W* is solved for, not iterated.
  q0 <- limb_rates(s, max(sd_of(w_win), 1e-6))
  q0 <- q0[is.finite(q0) & q0 > 0]
  if (length(q0) && is.finite(noise) && noise > 0) {
    want <- control$rate.crit * min(q0) / 3
    if (want > 0 && sd_of(w_win) > want) {
      w_new <- min(max(w_win, (noise * sqrt(12 * dt) / want)^(2 / 3)), dur / 8)
      if (w_new > w_win * 1.01) {
        w_win <- w_new
        # A hold shorter than the window it is measured over is no evidence at all - a smoothed slope
        # cannot vary independently within its own support - so widening lifts the hold with it. Only a
        # DERIVED hold, though: a number the user chose is the shortest bottom they want reported, and
        # silently raising it would drop bottoms they asked to see while the console still printed their
        # value. When they set it, the window is capped at the hold instead, and the rule stays honest
        # about which one it obeyed.
        if (identical(settings$phase_duration_source, "user")) w_win  <- min(w_win, w_hold)
        else                                                   w_hold <- min(max(w_hold, w_win), dur / 4)
        s <- .depthRate(z, tnum, w_win, dt = dt)
      }
    }
  }

  # The floor guards a degenerate limb only: after widening, `crit` is by construction well above the
  # slope's noise wherever the limb was measurable at all. THREE standard errors, not one - at one, a
  # Gaussian slope clears the floor 16% of the time, which is often enough that a flat noisy record
  # reported a descent as "established" in 99% of draws, and `established` is exactly what
  # .warnDivePhases() reads to decide whether a limb was ever seen. A floor a limb can clear on noise
  # alone silences the check that exists to catch a limb that was not there.
  crit_floor <- max(3 * sd_of(w_win), 1e-6)
  qq <- limb_rates(s, crit_floor)
  crit_of <- function(q) if (is.finite(q) && q > 0) max(control$rate.crit * q, crit_floor) else crit_floor
  crit_d <- crit_of(qq[1]); crit_a <- crit_of(qq[2])

  # How long the criterion must hold for the limb to count as SEEN. Half the measurement window,
  # floored at three samples: swept against a flat noisy record at 1 and 20 Hz, a quarter-window still
  # let 0.5% through at 1 Hz and a half-window let none through at either, while a full window bought
  # nothing further and cost the shortest dives their descent entirely.
  w_begin <- max(w_win / 2, 3 * dt)
  # The arrival band is `1 - bottom.prop` of the limb's own depth range - the SAME tolerance the
  # geometric rule uses to define its bottom outright, so the two methods are nested rather than
  # unrelated and one argument governs "how near the deepest point counts as the bottom" for both.
  tol_f <- 1 - control$bottom.prop
  d <- .diveLimbEnd(s, z, tnum, i_peak, crit_d, w_hold, begin_s = w_begin, tol_frac = tol_f)
  # The ascent is the descent of the same dive played backwards: reverse the series, negate the slope,
  # and let one routine answer both. Reversed time runs forward from the LAST FINITE timestamp - not
  # from `tnum[m]`, which is NA often enough to matter and would make every reversed time NA, so no hold
  # could ever be met and the ascent label would spread back across the whole bottom.
  t_end <- suppressWarnings(max(tnum[is.finite(tnum)]))
  a <- .diveLimbEnd(-rev(s), rev(z), t_end - rev(tnum), m + 1L - i_peak, crit_a, w_hold,
                    begin_s = w_begin, tol_frac = tol_f)

  d_end   <- d$end
  a_start <- if (isTRUE(a$established)) m + 1L - a$end else m + 1L
  # A V-dive leaves both limbs unresolved and both reaching the apex, so they meet on the apex sample;
  # one of them must yield. Descent keeps it, the bottom stays empty, and the profile is reported as the
  # DA it is. This is the case that separates the rate rule from a proportion-of-depth rule.
  if (a_start <= d_end) a_start <- d_end + 1L

  # A low signed rate can also describe slow continued transit. Resolve vertical movement over the
  # measurement scale, independently of the shape classifier or its peak-prominence settings.
  max_dir <- if ("bottom.max.directionality" %in% names(control))
               control$bottom.max.directionality else 0.60
  refined <- FALSE
  if (isTRUE(d$established) && isTRUE(a$established) && a_start - d_end > 2L) {
    resolution <- max(if (is.finite(noise)) 3 * noise else 0,
                       min(crit_d, crit_a) * w_win, 1e-6)
    bottom <- .diveValidateBottom(z, tnum, d_end + 1L, a_start - 1L, w_win,
                                  resolution, max_dir)
    if (isTRUE(bottom$refined)) {
      d_end <- bottom$first - 1L; a_start <- bottom$last + 1L
      if (bottom$first >= bottom$last) { d_end <- which.max(z); a_start <- d_end + 1L }
      refined <- TRUE
    }
  }

  ph <- rep("bottom", m)
  if (d_end >= 1L) ph[seq_len(d_end)] <- "descent"
  if (a_start <= m) ph[a_start:m] <- "ascent"
  out(ph, descent = d$established, ascent = a$established, bottom_refined = refined)
}


#######################################################################################################
# Per-dive reduction ##################################################################################
#######################################################################################################

#' Circular mean (degrees) and mean resultant length. `mean_angle` is NA when the resultant is too
#' short to have a direction worth reporting.
#' @keywords internal
#' @noRd
.diveCircular <- function(deg) {
  z <- deg[is.finite(deg)]
  if (!length(z)) return(c(mean_angle = NA_real_, mrl = NA_real_))
  r <- z * pi / 180
  C <- mean(cos(r)); S <- mean(sin(r))
  mrl <- sqrt(C^2 + S^2)
  ang <- if (mrl < 0.1) NA_real_ else (atan2(S, C) * 180 / pi) %% 360
  c(mean_angle = ang, mrl = mrl)
}

#' The empty table with the full fixed schema, so a zero-dive run still rbinds with a non-empty one.
#' @keywords internal
#' @noRd
.diveMetricsSchema <- function(variables, circular.variables, statistics, by.phase, shape = NULL) {
  base <- data.frame(
    ID = character(0), dive_id = integer(0),
    start = as.POSIXct(character(0)), end = as.POSIXct(character(0)),
    reference = character(0), direction = character(0),
    depth_threshold_m = numeric(0), surface_band_m = numeric(0), phase_method = character(0),
    duration_s = numeric(0), n_samples = integer(0),
    max_depth_m = numeric(0), max_depth_time = as.POSIXct(character(0)),
    baseline_depth_m = numeric(0), amplitude_m = numeric(0), prominence_m = numeric(0),
    mean_depth_m = numeric(0), sd_depth_m = numeric(0),
    descent_duration_s = numeric(0), bottom_duration_s = numeric(0), ascent_duration_s = numeric(0),
    descent_rate_mean = numeric(0), descent_rate_q90 = numeric(0),
    ascent_rate_mean = numeric(0), ascent_rate_q90 = numeric(0),
    bottom_depth_mean_m = numeric(0), bottom_depth_sd_m = numeric(0),
    phase_structure = character(0),
    vertical_distance_m = numeric(0), n_reversals = integer(0),
    inter_dive_s = numeric(0), inter_dive_censored = logical(0),
    complete = logical(0), truncated_start = logical(0), truncated_end = logical(0),
    n_gaps = integer(0), gap_s = numeric(0), censoring = character(0),
    depth_attenuation = numeric(0),
    depth_coverage = numeric(0), shape_supported = logical(0), stringsAsFactors = FALSE)
  if (!is.null(shape)) {
    base$dive_shape <- character(0)
    base$dive_shape_status <- character(0)
    base$shape_broadness <- numeric(0)
    base$shape_n_peaks <- integer(0)
    base$shape_prominence_m <- numeric(0)
  }
  for (v in variables) {
    circ <- v %in% circular.variables
    stats_for_channel <- if (v %in% .oxygenChannels() && !circ) c("n", statistics) else statistics
    nms <- if (circ) c(paste0(v, "_mean_angle"), paste0(v, "_mrl"))
           else paste0(v, "_", stats_for_channel)
    # t() so the statistic varies fastest, matching the order .diveMetricsOne() assigns columns in.
    # Without it the empty table and a populated one hold the same NAMES in a different ORDER, and the
    # fixed-schema promise (rbind across a mixed cohort always works) quietly stops being true.
    if (by.phase) nms <- c(nms, as.vector(t(outer(paste0(v, c("_descent", "_bottom", "_ascent")),
                                                  if (circ) c("_mean_angle") else paste0("_", stats_for_channel),
                                                  paste0))))
    for (nm in nms) base[[nm]] <- numeric(0)
  }
  base
}

#' Why a dive's extent may not be the animal's: the record's own limits.
#'
#' A dive is CENSORED when something other than the animal ended it. Three causes, deliberately kept
#' distinct because they mean different things to an analyst:
#' \itemize{
#'   \item \code{"boundary"} - the tag started or stopped mid-dive. The dive is real; its duration is a
#'     lower bound. Retained rather than dropped (following tagtools' `findall`), because discarding
#'     boundary dives biases the duration distribution against long ones.
#'   \item \code{"time_gap"} - the record itself stopped: no samples at all for longer than `max.gap`.
#'   \item \code{"depth_gap"} - samples kept arriving but the DEPTH channel went dark for longer than
#'     `max.gap`. Indistinguishable from `time_gap` in what it costs us, invisible in the timestamps.
#' }
#' `"mixed"` when more than one applies, `"none"` when the animal alone opened and closed the dive.
#'
#' Both gap causes are charged at the EDGES, not the interior: `.diveSplitOnGaps()` has already cut the
#' dive at any interruption longer than `max.gap`, so a surviving dive contains none. What remains to
#' record is which of its two ends an interruption made, and how much record was lost there. The interior
#' is still counted, because a caller may hand-annotate `dive_id` without going through
#' \code{\link{detectDives}} at all.
#' @keywords internal
#' @noRd
.diveCensorMap <- function(tnum, depth, max.gap) {
  # O(n) once per deployment. Returns, per sample, the SPAN of the censoring dropout it belongs to (0
  # if none) and that dropout's id. The span is what `gap_s` charges: a depth channel that goes dark
  # for 8.7 h while samples keep arriving at 20 Hz costs exactly as much record as 8.7 h of silence,
  # and the timestamps alone will never say so.
  n <- length(depth)
  span <- numeric(n); rid <- integer(n)
  rr <- rle(!is.finite(depth))
  e <- cumsum(rr$lengths); st <- e - rr$lengths + 1L
  for (m in which(rr$values)) {
    sp <- tnum[e[m]] - tnum[st[m]]
    if (is.finite(sp) && sp > max.gap) { span[st[m]:e[m]] <- sp; rid[st[m]:e[m]] <- m }
  }
  list(span = span, rid = rid)
}

#' @keywords internal
#' @noRd
.diveCensoring <- function(i0, i1, tnum, dark, max.gap, n_total) {
  n_int <- 0L; lost <- 0; time_gap <- FALSE; depth_gap <- FALSE
  if (i1 > i0) {
    dt <- diff(tnum[i0:i1])
    w <- which(dt > max.gap)
    if (length(w)) { n_int <- n_int + length(w); lost <- lost + sum(dt[w], na.rm = TRUE); time_gap <- TRUE }
    ri <- unique(dark$rid[i0:i1]); ri <- ri[ri > 0]
    if (length(ri)) {
      depth_gap <- TRUE; n_int <- n_int + length(ri)
      for (m in ri) lost <- lost + dark$span[match(m, dark$rid)]
    }
  }
  # the interruption that made each end of this dive, if any
  for (side in c("before", "after")) {
    j <- if (side == "before") i0 - 1L else i1 + 1L
    if (j < 1L || j > n_total) next
    step <- if (side == "before") tnum[i0] - tnum[j] else tnum[j] - tnum[i1]
    hit_t <- is.finite(step) && step > max.gap
    hit_d <- dark$span[j] > 0
    if (!hit_t && !hit_d) next
    n_int <- n_int + 1L
    if (hit_t) time_gap <- TRUE
    if (hit_d) depth_gap <- TRUE
    # one interruption, charged once: when the record both jumped and went dark at the same edge the
    # two spans describe the SAME lost stretch, so take the longer rather than their sum
    lost <- lost + max(if (hit_t) step else 0, if (hit_d) dark$span[j] else 0)
  }
  bound <- i0 <= 1L || i1 >= n_total
  code <- c("boundary", "time_gap", "depth_gap")[c(bound, time_gap, depth_gap)]
  list(n_gaps = n_int, gap_s = if (is.finite(lost)) lost else 0,
       censoring = if (!length(code)) "none" else if (length(code) > 1L) "mixed" else code)
}

#' Reduce ONE annotated deployment to one row per dive.
#' @keywords internal
#' @noRd
.diveMetricsOne <- function(x, id, datetime.col, depth.col, variables, circular.variables,
                            statistics, by.phase, shape = NULL) {
  did <- x[["dive_id"]]
  if (!any(did > 0, na.rm = TRUE))
    return(.diveMetricsSchema(variables, circular.variables, statistics, by.phase, shape))

  tnum <- .asTimeSeconds(x[[datetime.col]])
  tpos <- x[[datetime.col]]
  d <- .asNumericSafe(x[[depth.col]])
  b <- if ("depth_baseline" %in% names(x)) .asNumericSafe(x[["depth_baseline"]]) else rep(0, nrow(x))
  ph <- as.character(x[["dive_phase"]])
  n_total <- nrow(x)
  shape_resolution <- if (!is.null(shape)) .diveShapeResolution(d) else NULL

  # provenance: the settings that produced these dives travel with every row
  pr <- Filter(function(r) identical(r$step, "detectDives"), .getMeta(x)$processing)
  p <- if (length(pr)) pr[[length(pr)]] else list()
  bin_s <- .diveDepthBin(.getMeta(x))

  # the gap rule must be the one detectDives SPLIT on, not a fresh guess, or the metrics can report a
  # dive as uninterrupted that the detector had already cut in two
  max_gap <- suppressWarnings(as.numeric(p$max_gap_s %||% NA))
  if (!is.finite(max_gap)) {
    med_dt <- suppressWarnings(stats::median(diff(tnum), na.rm = TRUE))
    max_gap <- max(60, 10 * (if (is.finite(med_dt) && med_dt > 0) med_dt else 1))
  }
  dark <- .diveCensorMap(tnum, d, max_gap)

  # The window the phase rule was CONFIGURED with, so the rates reported per phase are measured much
  # the way the phases were cut. Not exactly: on a dive where the phase rule widened its window
  # adaptively - a coarse or slow depth channel - it used a wider one than this, and the difference is
  # not recoverable from the provenance because the widening is per dive. The rates are then measured
  # over a narrower span than the boundaries were, which costs precision and never correctness.
  # Falls back to the derivation detectDives uses when there is no provenance at all: a hand-annotated
  # `dive_id` is a supported input here.
  dt_med <- suppressWarnings(stats::median(diff(tnum), na.rm = TRUE))
  if (!is.finite(dt_med) || dt_med <= 0) dt_med <- 1
  phase_win0 <- suppressWarnings(as.numeric(p$phase_window_s %||% NA))
  if (!is.finite(phase_win0) || phase_win0 <= 0) phase_win0 <- max(5, 3 * dt_med)

  ids <- sort(unique(did[did > 0]))
  pos <- which(did > 0)                       # one pass, rather than a which() per dive per question
  i0v <- as.integer(tapply(pos, did[pos], min))[order(sort(unique(did[pos])))]
  i1v <- as.integer(tapply(pos, did[pos], max))[order(sort(unique(did[pos])))]
  rows <- lapply(ids, function(k) {
    idx <- which(did == k)
    i0 <- min(idx); i1 <- max(idx)
    tt <- tnum[idx]; dd <- d[idx]; pp <- ph[idx]
    dur <- suppressWarnings(max(tt, na.rm = TRUE) - min(tt, na.rm = TRUE))
    fin <- is.finite(dd)
    amp <- suppressWarnings(max(abs(dd - b[idx])[fin], na.rm = TRUE))
    i_ext <- if (any(fin)) idx[which.max(abs(dd - b[idx]))] else i0

    # phase spans, measured from real timestamps (never n * dt)
    pdur <- vapply(c("descent", "bottom", "ascent"), function(q) {
      w <- which(pp == q)
      if (length(w) < 2L) 0 else suppressWarnings(max(tt[w], na.rm = TRUE) - min(tt[w], na.rm = TRUE))
    }, numeric(1))
    present <- c(descent = pdur[["descent"]] > 0, bottom = pdur[["bottom"]] > 0, ascent = pdur[["ascent"]] > 0)
    structure_code <- paste0(if (present[["descent"]]) "D" else "",
                             if (present[["bottom"]]) "B" else "",
                             if (present[["ascent"]]) "A" else "")
    if (!nzchar(structure_code)) structure_code <- "X"
    shape_ok <- sum(present) >= 2L

    # Vertical rates within each phase, from the depth series itself - but over the SAME window the
    # phase rule used, not a one-sample difference. A one-sample difference of a quantised channel
    # returns one quantum per sampling interval, so `descent_rate_q90` was reporting the pressure
    # transducer rather than the animal: on a 20 Hz record its 90th percentile came out at 1.60 m/s
    # against a true ascent of 0.21 m/s. `descent_rate_mean` was unaffected (the noise is zero-mean)
    # and is unchanged by the switch.
    phase_win <- max(min(phase_win0, if (is.finite(dur) && dur > 0) dur / 8 else phase_win0),
                     3 * dt_med)
    rate <- .depthRate(dd, tt, phase_win, dt = dt_med)
    rq <- function(q, f) { w <- which(pp == q & is.finite(rate)); if (!length(w)) NA_real_ else f(rate[w]) }
    q90 <- function(z) suppressWarnings(stats::quantile(abs(z), 0.90, na.rm = TRUE, names = FALSE))

    # amplitude-filtered reversals: direction changes exceeding the wiggle amplitude
    wig <- suppressWarnings(as.numeric(p$wiggle_amplitude_m %||% NA))
    if (!is.finite(wig)) wig <- 0.5
    n_rev <- .diveReversals(dd, wig)

    cen <- .diveCensoring(i0, i1, tnum, dark, max_gap, n_total)

    # Worst-case peak retention of a triangular excursion of duration T under bin-averaging at width L.
    # Bin-averaging is phase-dependent in a way a centred filter is not: the apex may fall mid-bin (best)
    # or on a boundary (worst), and the spread between them is real, so the BOUND is reported rather than
    # the lucky case. With the apex on a boundary the bin is filled by the flank once T >= 2L, giving
    # 1 - L/T; below that the bin holds only half the triangle (area T/4), giving T/(4L). They meet at
    # T = 2L, both 0.5. Verified against a direct numerical convolution swept over bin phase.
    att <- if (is.finite(bin_s) && bin_s > 0 && is.finite(dur) && dur > 0) {
             max(0, min(1, if (dur >= 2 * bin_s) 1 - bin_s / dur else dur / (4 * bin_s)))
           } else 1

    row <- data.frame(
      ID = id, dive_id = as.integer(k),
      start = tpos[i0], end = tpos[i1],
      reference = as.character(p$reference %||% NA_character_),
      direction = as.character(p$direction %||% NA_character_),
      depth_threshold_m = suppressWarnings(as.numeric(p$depth_threshold_m %||% NA)),
      surface_band_m = suppressWarnings(as.numeric(p$surface_band_m %||% NA)),
      phase_method = as.character(p$phase_method %||% NA_character_),
      duration_s = dur, n_samples = length(idx),
      max_depth_m = suppressWarnings(max(dd, na.rm = TRUE)),
      max_depth_time = tpos[i_ext],
      baseline_depth_m = b[i0],
      # amplitude is measured from the REFERENCE, prominence from the higher of the two cols bounding
      # this dive. For an isolated dive that col sits at the hysteresis band, so prominence is a little
      # under amplitude; for a dive carved out of a W one col is the saddle, and the gap between the two
      # numbers is exactly how much of the depth was this dive's own rather than its neighbour's.
      amplitude_m = amp, prominence_m = .diveProminenceOf(abs(dd - b[idx])),
      mean_depth_m = mean(dd, na.rm = TRUE), sd_depth_m = stats::sd(dd, na.rm = TRUE),
      descent_duration_s = if (shape_ok) pdur[["descent"]] else NA_real_,
      bottom_duration_s  = if (shape_ok) pdur[["bottom"]]  else NA_real_,
      ascent_duration_s  = if (shape_ok) pdur[["ascent"]]  else NA_real_,
      descent_rate_mean = if (shape_ok) rq("descent", function(z) mean(z, na.rm = TRUE)) else NA_real_,
      descent_rate_q90  = if (shape_ok) rq("descent", q90) else NA_real_,
      ascent_rate_mean  = if (shape_ok) rq("ascent",  function(z) mean(z, na.rm = TRUE)) else NA_real_,
      ascent_rate_q90   = if (shape_ok) rq("ascent",  q90) else NA_real_,
      bottom_depth_mean_m = if (shape_ok && present[["bottom"]]) mean(dd[pp == "bottom"], na.rm = TRUE) else NA_real_,
      bottom_depth_sd_m   = if (shape_ok && present[["bottom"]]) stats::sd(dd[pp == "bottom"], na.rm = TRUE) else NA_real_,
      phase_structure = structure_code,
      vertical_distance_m = sum(abs(diff(dd)), na.rm = TRUE),
      n_reversals = if (shape_ok) n_rev else NA_integer_,
      inter_dive_s = NA_real_, inter_dive_censored = NA,
      complete = identical(cen$censoring, "none"),
      truncated_start = i0 <= 1L, truncated_end = i1 >= n_total,
      n_gaps = as.integer(cen$n_gaps), gap_s = cen$gap_s, censoring = cen$censoring,
      depth_attenuation = att,
      # fraction of this dive's samples that actually carry a depth. A long dive with low coverage is a
      # dropout, not a foray - this is the number that tells the two apart.
      depth_coverage = mean(is.finite(dd)),
      shape_supported = shape_ok,
      stringsAsFactors = FALSE)

    if (!is.null(shape)) {
      classification <- .classifyDiveShapeOne(
        dd, b[idx], tt, p$direction, row$complete, shape,
        resolution = shape_resolution, contiguous = length(idx) == i1 - i0 + 1L, phase = pp
      )
      for (nm in names(classification)) row[[nm]] <- classification[[nm]]
    }

    for (v in variables) {
      circ <- v %in% circular.variables
      oxygen <- v %in% .oxygenChannels() && !circ
      stats_for_channel <- if (oxygen) c("n", statistics) else statistics
      if (!v %in% names(x)) {
        # An absent channel yields a full block of NA, silently: that is the deliberate contract here,
        # because a mixed cohort legitimately lacks channels in some deployments. The one exception is a
        # bare tail-beat name, which no longer exists - those columns are named after the backend that
        # produced them - so a script written against the old name would otherwise get a plausible-looking
        # table of nothing. That case, and only that case, is worth a word.
        .warnRenamedTailBeatVar(v, names(x))
        nms <- if (circ) c(paste0(v, "_mean_angle"), paste0(v, "_mrl")) else paste0(v, "_", stats_for_channel)
        for (nm in nms) row[[nm]] <- NA_real_
        if (by.phase) for (q in c("descent", "bottom", "ascent"))
          for (st in (if (circ) "mean_angle" else stats_for_channel)) row[[paste0(v, "_", q, "_", st)]] <- NA_real_
        next
      }
      vv <- .asNumericSafe(x[[v]])[idx]
      if (circ) {
        cs <- .diveCircular(vv)
        row[[paste0(v, "_mean_angle")]] <- cs[["mean_angle"]]; row[[paste0(v, "_mrl")]] <- cs[["mrl"]]
      } else {
        if (oxygen) row[[paste0(v, "_n")]] <- as.numeric(sum(is.finite(vv)))
        if ("mean" %in% statistics) row[[paste0(v, "_mean")]] <-
          if (oxygen && !any(is.finite(vv))) NA_real_ else mean(vv, na.rm = TRUE)
        if ("sd"   %in% statistics) row[[paste0(v, "_sd")]]   <- stats::sd(vv, na.rm = TRUE)
      }
      if (by.phase) for (q in c("descent", "bottom", "ascent")) {
        w <- pp == q
        if (circ) row[[paste0(v, "_", q, "_mean_angle")]] <- .diveCircular(vv[w])[["mean_angle"]]
        else {
          if (oxygen) row[[paste0(v, "_", q, "_n")]] <- as.numeric(sum(is.finite(vv[w])))
          if ("mean" %in% statistics) row[[paste0(v, "_", q, "_mean")]] <-
            if (oxygen && !any(is.finite(vv[w]))) NA_real_ else mean(vv[w], na.rm = TRUE)
          if ("sd"   %in% statistics) row[[paste0(v, "_", q, "_sd")]]   <- stats::sd(vv[w], na.rm = TRUE)
        }
      }
    }
    row
  })
  out <- do.call(rbind, rows)
  # Inter-dive interval: end of this dive to the start of the next. It is censored when the record
  # failed DURING the interval, which is not the same question as whether either bounding dive was
  # censored - an 8.7 h blackout between two clean dives yields an 8.7 h "surface interval" that
  # describes the sensor, not the animal. Deriving this from truncated_* alone (as it first did) let
  # exactly that row through as uncensored, and a user filtering on !inter_dive_censored to study
  # inter-dive behaviour would have kept the worst rows in the table.
  if (nrow(out) > 1L) {
    nxt <- c(as.numeric(out$start[-1]), NA_real_)
    out$inter_dive_s <- nxt - as.numeric(out$end)
    big <- which(diff(tnum) > max_gap)        # index i: the jump sits between sample i and i + 1
    darkcum <- cumsum(dark$rid > 0)
    between <- vapply(seq_len(nrow(out) - 1L), function(k) {
      a <- i1v[k]; b <- i0v[k + 1L]
      if (!is.finite(a) || !is.finite(b) || b <= a) return(FALSE)
      any(big >= a & big < b) || (b > a + 1L && darkcum[b - 1L] - darkcum[a] > 0)
    }, logical(1))
    # Boundary truncation deliberately plays no part here. An interval is bounded by a dive on each
    # side, so neither of its neighbours can be the dive the record cut short - `truncated_end` holds
    # only for the last dive, which has no successor, and `truncated_start` only for the first, which is
    # never a successor. ORing them in (as this first did) was unreachable code dressed as a safeguard.
    out$inter_dive_censored <- c(between, NA)
  }
  out
}

#' Count direction reversals whose amplitude exceeds `min.amp` (wiggles within a dive).
#' @keywords internal
#' @noRd
.diveReversals <- function(z, min.amp) {
  z <- z[is.finite(z)]
  if (length(z) < 3L || !is.finite(min.amp) || min.amp <= 0) return(0L)
  # walk the series, committing a turning point only once the move away from it clears min.amp
  n <- 0L; last_ext <- z[1]; dir <- 0L
  for (i in 2:length(z)) {
    delta <- z[i] - last_ext
    if (abs(delta) < min.amp) next
    d_now <- if (delta > 0) 1L else -1L
    if (dir != 0L && d_now != dir) n <- n + 1L
    dir <- d_now; last_ext <- z[i]
  }
  as.integer(n)
}


#######################################################################################################
# Dive diagnostics ####################################################################################
#######################################################################################################
#
# Opt-in gather inside the loop, decoupled render afterwards - the architecture already used by
# processTagData's correction diagnostics (R/utils-processing-diagnostics.R). Nothing is computed
# unless the caller asked for a plot.

#' Gather everything the dive panels need for ONE deployment, decimated for drawing.
#' @keywords internal
#' @noRd
.captureDiveDiag <- function(id, tnum, depth, baseline, dive_id, phase, settings, resid,
                             control, target.n = 4000L) {
  n <- length(depth)
  if (!n) return(NULL)
  idx <- seq(1L, n, by = max(1L, n %/% as.integer(target.n)))

  # threshold sensitivity: how many dives would each candidate threshold have produced? This is the
  # panel that tells a user whether their choice sits on a plateau or on a cliff.
  sweep <- NULL
  if (isTRUE(control$sensitivity.sweep > 0) || is.null(control$sensitivity.sweep)) {
    k <- 12L
    hi <- suppressWarnings(stats::quantile(abs(resid), 0.995, na.rm = TRUE, names = FALSE))
    if (is.finite(hi) && hi > 0) {
      cand <- seq(max(settings$surface.band * 1.5, hi / 60), hi, length.out = k)
      cnt <- vapply(cand, function(th) {
        band <- min(settings$surface.band, th / 2)
        r <- .diveRuns(resid, tnum, th, band, sign = if (identical(control$direction, "up")) -1 else 1)
        if (!nrow(r)) return(0)
        r <- .diveScreenRuns(
               .diveSplitOnProminence(.diveSplitOnGaps(r, tnum, depth, settings$max.gap), resid,
                                      settings$min.prominence),
               resid, tnum, settings$min.amplitude, settings$min.duration, length(depth))
        nrow(r)
      }, numeric(1))
      sweep <- data.frame(threshold = cand, n_dives = cnt)
    }
  }

  # a handful of representative dives, at full resolution, for the phase-boundary panel: the shortest,
  # the median and the longest, because a phase rule that works on one often fails the others
  ex <- list()
  ids <- sort(unique(dive_id[dive_id > 0]))
  if (length(ids)) {
    durs <- vapply(ids, function(k) { w <- which(dive_id == k); diff(range(tnum[w])) }, numeric(1))
    pick <- unique(ids[c(which.min(durs), which.min(abs(durs - stats::median(durs))), which.max(durs))])
    ex <- lapply(pick, function(k) {
      w <- which(dive_id == k)
      w <- max(1L, min(w) - 20L):min(n, max(w) + 20L)          # a little context either side
      list(id = k, t = tnum[w] - tnum[w][1], depth = depth[w], baseline = baseline[w],
           phase = as.character(phase)[w], in_dive = dive_id[w] == k)
    })
  }
  list(id = id, t = tnum[idx], depth = depth[idx], baseline = baseline[idx],
       dive_id = dive_id[idx], phase = as.character(phase)[idx],
       settings = settings, sweep = sweep, examples = ex,
       n_dives = length(ids), direction = control$direction)
}

#' Panel 1: the depth trace with the reference overlaid and detected dives shaded.
#' @keywords internal
#' @noRd
.drawDiveTracePanel <- function(d, theme) {
  t <- (d$t - d$t[1]) / 3600
  graphics::par(mar = c(3.8, 5.0, 2.6, 1.2), mgp = c(3, 0.55, 0), tcl = -0.22)
  ylim <- rev(range(c(d$depth, d$baseline), na.rm = TRUE))
  graphics::plot(NA, xlim = range(t, na.rm = TRUE), ylim = ylim, axes = FALSE, xlab = "", ylab = "")
  graphics::rect(graphics::par("usr")[1], graphics::par("usr")[3], graphics::par("usr")[2],
                 graphics::par("usr")[4], col = theme$panel, border = NA)
  # shade each detected dive so the reader sees WHAT was called a dive, not just the count
  runs <- rle(d$dive_id > 0)
  e <- cumsum(runs$lengths); s <- e - runs$lengths + 1L
  for (i in which(runs$values)) {
    graphics::rect(t[s[i]], ylim[1], t[e[i]], ylim[2],
                   col = grDevices::adjustcolor(theme$night, 0.16), border = NA)
  }
  graphics::lines(t, d$depth, col = theme$ink, lwd = 0.8)
  graphics::lines(t, d$baseline, col = "#c62828", lwd = 1.3, lty = 2)
  graphics::axis(1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.8 * theme$cex)
  graphics::axis(2, las = 1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.8 * theme$cex)
  graphics::mtext("Time (h)", 1, line = 2.2, col = theme$axis, cex = 0.85 * theme$cex)
  graphics::mtext("Depth (m)", 2, line = 3.4, col = theme$ink, cex = 0.9 * theme$cex, font = 2)
  graphics::mtext(sprintf("%s  \u00b7  %d dive%s  \u00b7  reference shown dashed", d$id, d$n_dives,
                          if (d$n_dives != 1) "s" else ""),
                  3, line = 0.5, adj = 0, font = 2, col = theme$ink, cex = 0.95 * theme$cex)
  graphics::box(col = theme$axis)
}

#' Panel 2: threshold sensitivity. A choice on a cliff is a choice worth revisiting.
#' @keywords internal
#' @noRd
.drawDiveSweepPanel <- function(d, theme) {
  graphics::par(mar = c(3.8, 5.0, 2.6, 1.2), mgp = c(3, 0.55, 0), tcl = -0.22)
  if (is.null(d$sweep) || !nrow(d$sweep)) { .drawEmptyPanel("no sensitivity sweep available"); return(invisible()) }
  s <- d$sweep
  graphics::plot(NA, xlim = range(s$threshold), ylim = c(0, max(s$n_dives, 1)), axes = FALSE, xlab = "", ylab = "")
  graphics::rect(graphics::par("usr")[1], graphics::par("usr")[3], graphics::par("usr")[2],
                 graphics::par("usr")[4], col = theme$panel, border = NA)
  graphics::lines(s$threshold, s$n_dives, col = theme$ink, lwd = 1.6)
  graphics::points(s$threshold, s$n_dives, pch = 16, cex = 0.7, col = theme$ink)
  graphics::abline(v = d$settings$depth.threshold, col = "#c62828", lwd = 1.5)
  graphics::axis(1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.8 * theme$cex)
  graphics::axis(2, las = 1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.8 * theme$cex)
  graphics::mtext("Depth threshold (m)", 1, line = 2.2, col = theme$axis, cex = 0.85 * theme$cex)
  graphics::mtext("Dives detected", 2, line = 3.4, col = theme$ink, cex = 0.9 * theme$cex, font = 2)
  graphics::mtext("Threshold sensitivity", 3, line = 0.9, adj = 0, font = 2, col = theme$ink, cex = 0.95 * theme$cex)
  graphics::mtext("choose the threshold BEFORE looking at your response variable", 3, line = 0.05, adj = 0,
                  col = theme$subtitle, cex = 0.72 * theme$cex)
  graphics::box(col = theme$axis)
}

#' Panel 3: representative dive profiles with the phase boundaries drawn on.
#'
#' This is the panel that makes the phase rule auditable: a reader sees where descent was judged to end
#' and ascent to begin, on real profiles, rather than trusting a summary duration.
#' @keywords internal
#' @noRd
.drawDivePhasePanel <- function(d, theme) {
  ex <- d$examples
  graphics::par(mar = c(3.6, 5.0, 2.4, 1.0), mgp = c(3, 0.55, 0), tcl = -0.22)
  if (!length(ex)) { .drawEmptyPanel("no dives to illustrate"); return(invisible()) }
  cols <- c(descent = "#1565c0", bottom = "#2e7d32", ascent = "#ef6c00", inter_dive = "grey70")
  graphics::layout(matrix(seq_len(length(ex)), 1, length(ex)))
  for (e in ex) {
    graphics::par(mar = c(3.6, 4.4, 2.4, 0.8))
    graphics::plot(NA, xlim = range(e$t), ylim = rev(range(e$depth, na.rm = TRUE)),
                   axes = FALSE, xlab = "", ylab = "")
    graphics::rect(graphics::par("usr")[1], graphics::par("usr")[3], graphics::par("usr")[2],
                   graphics::par("usr")[4], col = theme$panel, border = NA)
    graphics::lines(e$t, e$baseline, col = "#c62828", lwd = 1.1, lty = 2)
    # colour each sample by the phase it was assigned
    for (q in names(cols)) {
      w <- which(e$phase == q)
      if (length(w)) graphics::points(e$t[w], e$depth[w], col = cols[[q]], pch = 16, cex = 0.45)
    }
    graphics::axis(1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.75 * theme$cex)
    graphics::axis(2, las = 1, col = NA, col.ticks = theme$axis, col.axis = theme$axis, cex.axis = 0.75 * theme$cex)
    graphics::mtext("Time (s)", 1, line = 2.1, col = theme$axis, cex = 0.78 * theme$cex)
    graphics::mtext(sprintf("dive %d", e$id), 3, line = 0.4, adj = 0, font = 2,
                    col = theme$ink, cex = 0.85 * theme$cex)
    graphics::box(col = theme$axis)
  }
  graphics::layout(1)
}

#' Render every gathered dive bundle to the requested devices.
#' @keywords internal
#' @noRd
.renderDiveDiagnostic <- function(bundles, plot = FALSE, plot.file = NULL, theme = plotTheme()) {
  bundles <- Filter(Negate(is.null), bundles)
  if (!length(bundles)) return(invisible(NULL))
  draw <- function(to.file = FALSE, unicode = TRUE) {
    old <- graphics::par(family = theme$font.family, no.readonly = TRUE)
    on.exit(graphics::par(old), add = TRUE)
    for (b in bundles) {
      graphics::layout(matrix(c(1, 2), 2, 1), heights = c(1.25, 1))
      .drawDiveTracePanel(b, theme)
      .drawDiveSweepPanel(b, theme)
      graphics::layout(1)
      .drawDivePhasePanel(b, theme)
    }
  }
  .renderToDevices(draw, plot = plot, plot.file = plot.file, width = 11, height = 8.5, cairo = TRUE)
}


#' Warn once per variable that a requested per-dive column is a bare tail-beat name, which no longer
#' exists, when a backend-suffixed sibling is present to point at.
#'
#' Deliberately narrow. `diveMetrics()` NA-fills any absent variable in silence, which is the right
#' contract for a cohort whose deployments carry different channels. But `tbf_hz` and `tbf_amplitude`
#' were real column names until the backends began naming their own output, so a script carrying the old
#' name is a migration error rather than a missing channel, and it is worth distinguishing.
#' @keywords internal
#' @noRd
.warnRenamedTailBeatVar <- local({
  seen <- character(0)
  function(v, have) {
    if (!grepl("^tbf_(hz|amplitude)$", v) || v %in% seen) return(invisible(NULL))
    sib <- grep(paste0("^", v, "_"), have, value = TRUE)
    if (!length(sib)) return(invisible(NULL))
    seen <<- c(seen, v)
    cli::cli_warn(c("{.field {v}} is not a column: tail-beat estimates are named after the backend that produced them.",
                    "i" = "Available here: {.field {sib}}.",
                    "i" = "{.fn tailBeatColumn} resolves the right one for backend-agnostic code."))
    invisible(NULL)
  }
})

# Dive-detection reporting and warning helpers.

# detectDives helpers ----

#' Render the "Detection settings" block: every setting that decides what becomes a dive, in one place.
#'
#' Each row says where its value came from. Which numbers the user chose and which the package inferred
#' from the record is the distinction a methods section needs, and it was previously scattered between
#' the header, a stray technical line and the summary.
#' @param lvl Resolved verbosity.
#' @param settings The resolved settings from `.diveDeriveSettings()`.
#' @param control The user's `diveControl()` object.
#' @keywords internal
#' @noRd
.reportDiveSettings <- function(lvl, settings, control) {
  if (lvl < 1L) return(invisible(NULL))
  src <- function(x) if (identical(x, "user")) "(user)" else "(derived)"

  # min.duration: when derived, say what derived it. A boxcar of the downsampling bin attenuates any
  # excursion short relative to its width, and the floor is what protects against reporting those.
  dur <- if (identical(settings$duration_source, "user")) {
    # a user value BELOW what the binning supports is worth flagging where it happens, not in a warning
    floor_s <- max(4 * (settings$depth_bin %||% 0), 4 * (settings$dt %||% 0), 10)
    if (is.finite(floor_s) && settings$min.duration < floor_s)
      sprintf("%.0f s (user; below the %.0f s the %.3g s binning supports)",
              settings$min.duration, floor_s, settings$depth_bin)
    else sprintf("%.0f s (user)", settings$min.duration)
  } else if (is.finite(settings$depth_bin) && settings$depth_bin > 0) {
    sprintf("%.0f s (derived: 4x the %.3g s downsampling bin)", settings$min.duration, settings$depth_bin)
  } else sprintf("%.0f s (derived)", settings$min.duration)

  rows <- c(
    Reference = as.character(control$reference),
    Direction = as.character(control$direction),
    `Depth threshold` = sprintf("%.2f m %s", settings$depth.threshold, src(settings$threshold_source)),
    `Surface band`    = sprintf("%.2f m %s", settings$surface.band, src(settings$band_source)),
    `Min. amplitude`  = if (identical(settings$amplitude_source, "derived"))
                          sprintf("%.2f m (derived: threshold - band)", settings$min.amplitude)
                        else sprintf("%.2f m (user)", settings$min.amplitude),
    # Inf is the internal sentinel for "never split a W-shaped excursion"; say that, not "Inf m"
    Prominence        = if (!is.finite(settings$min.prominence)) "not applied (excursions never split)"
                        else sprintf("%.2f m %s", settings$min.prominence, src(settings$prominence_source)),
    `Min. duration`   = dur,
    `Max. gap`        = sprintf("%.0f s %s", settings$max.gap, src(settings$gap_source)))

  # The phase rule's own scales, and only the ones the chosen rule actually uses. Both are seconds, so
  # what the rule demands of the animal reads the same at 1 Hz and at 200 Hz.
  rows <- c(rows, `Phase rule` = as.character(control$phase.method))
  if (identical(control$phase.method, "vertical.rate"))
    rows <- c(rows,
              `Rate window`  = sprintf("%.3g s %s", settings$phase.window,
                                       src(settings$phase_window_source)),
              `Min. phase`   = sprintf("%.3g s %s", settings$min.phase.duration,
                                       src(settings$phase_duration_source)),
              `Bottom directionality` = if (is.null(control$bottom.max.directionality)) "not checked"
                                       else sprintf("at most %.2f", control$bottom.max.directionality))
  else
    rows <- c(rows, `Bottom span` = sprintf("deeper than %.0f%% of amplitude", 100 * control$bottom.prop))

  # only meaningful where "auto" has a decision to make
  if (identical(control$reference, "auto"))
    rows <- c(rows, `Surface criterion` = sprintf("%.2f%% occupancy", 100 * control$min.surface.occupancy))
  # and the estimator only runs where some deployment resolves to a baseline reference
  if (!identical(control$reference, "surface"))
    rows <- c(rows, `Baseline estimator` = as.character(control$baseline.stat))

  .log_section(lvl, "Detection settings")
  .log_rows(lvl, rows)
  invisible(NULL)
}

#' One deployment's block: how the reference was decided, then the outcome.
#'
#' The two reason lines appear only where `reference = "auto"` had a decision to make; with an explicit
#' reference there is nothing to explain and they would be noise on every deployment.
#' @keywords internal
#' @noRd
.reportDiveDeployment <- function(lvl, res, settings, auto) {
  if (lvl < 2L) return(invisible(NULL))
  .log_arrow(lvl, "Reference: ", res$reference)
  if (!is.null(res$phases) && isTRUE(res$phases$n_bottom_refined > 0L))
    .log_arrow(lvl, res$phases$n_bottom_refined, " candidate bottom interval",
               if (res$phases$n_bottom_refined == 1L) "" else "s", " refined: directional transit")
  if (auto && is.finite(res$occupancy))
    .log_rows(lvl, c(`ZOC status` = if (isTRUE(res$zoc_anchored)) "anchored" else "not anchored",
                     `Surface occupancy` = sprintf("%.2f%% (%.1f m band)",
                                                   100 * res$occupancy, settings$surface.band)),
              min_level = 2L)
  invisible(NULL)
}

#' The SUMMARY block: what happened, in sections. Settings are reported by the header, not repeated here.
#' @keywords internal
#' @noRd
.reportDiveCohort <- function(lvl, n_done, n_total, refs, tot_dives, statuses, output.dir,
                              phase_tally = list()) {
  if (lvl < 1L) return(invisible(NULL))
  tick <- cli::col_green(cli::symbol$tick)

  dep <- c(Processed = sprintf("%d/%d", n_done, n_total))
  n_surf <- sum(refs == "surface", na.rm = TRUE); n_base <- sum(refs == "baseline", na.rm = TRUE)
  if (n_surf + n_base > 0)
    dep <- c(dep, `Surface reference` = format(n_surf), `Baseline reference` = format(n_base))
  .log_section(lvl, "Deployments")
  .log_rows(lvl, dep, symbols = c(tick, rep(cli::symbol$bullet, length(dep) - 1L)))

  n_none <- sum(statuses == "applied_no_dives")
  res <- c(`Dives detected` = format(tot_dives, big.mark = ","),
           `Deployments with dives` = format(n_done - n_none))
  # "1 deployment yielded no dives" rather than "applied_no_dives x1": zero dives is a documented
  # result, not a non-standard outcome, and the raw status string means nothing to a reader
  if (n_none > 0) res <- c(res, `Deployments without dives` = format(n_none))
  other <- statuses[!statuses %in% c("applied", "applied_no_dives")]
  if (length(other)) {
    tb <- table(other)
    res <- c(res, Skipped = paste(sprintf("%d (%s)", as.integer(tb), names(tb)), collapse = ", "))
  }
  n_refined <- sum(vapply(phase_tally, function(z) z$n_bottom_refined %||% 0L, numeric(1)))
  if (n_refined > 0) res <- c(res, `Candidate bottoms refined` = format(n_refined))
  .log_section(lvl, "Results")
  .log_rows(lvl, res)

  # What the phase rule actually produced, as a tally of D/B/A shorthand. A rule that is not working on
  # a record produces a well-formed table with a whole phase missing and says nothing; printing the
  # realised structure is what makes that visible without having to go looking for it.
  st <- unlist(lapply(phase_tally, function(z) z$structures), use.names = FALSE)
  if (length(st)) {
    tb <- sort(table(st), decreasing = TRUE)
    .log_section(lvl, "Phase structure")
    .log_rows(lvl, stats::setNames(sprintf("%s dive%s (%.0f%%)", format(as.integer(tb), big.mark = ","),
                                           ifelse(as.integer(tb) == 1, "", "s"),
                                           100 * as.integer(tb) / length(st)),
                                   .divePhaseLabel(names(tb))))
  }

  if (!is.null(output.dir)) {
    .log_section(lvl, "Output")
    .log_rows(lvl, c(Directory = output.dir))
  }
  cli::cli_text("")
  invisible(NULL)
}

#' Spell the D/B/A shorthand out, so the tally reads as dive shapes rather than as codes.
#' @keywords internal
#' @noRd
.divePhaseLabel <- function(code) {
  lab <- c(DBA = "descent + bottom + ascent", DA = "descent + ascent (no bottom)",
           DB = "descent + bottom (no ascent)", BA = "bottom + ascent (no descent)",
           D = "descent only", A = "ascent only", B = "bottom only", X = "unclassified")
  out <- unname(lab[code])
  ifelse(is.na(out), code, out)
}

#' Say so when a whole phase is missing from most dives.
#'
#' This is the check that would have caught the failure it exists because of. A phase rule that cannot
#' see a limb does not error and does not produce a malformed table: it produces a perfectly well-formed
#' one in which `ascent` never appears, and every downstream summary then silently describes half a
#' dive. Across five deployments the ascent fraction was exactly 0.0000 and nothing said a word.
#'
#' An empty BOTTOM is deliberately not warned about - a V-shaped dive has no bottom phase, and saying so
#' is the whole reason `"vertical.rate"` is the default. Dives the record cut short are excluded from
#' the count: a dive truncated by the start or end of the deployment legitimately lacks a limb.
#' @param tally Per-deployment phase tallies from `.divePhaseTally()`, each carrying `id`.
#' @param control The user's `diveControl()` object.
#' @keywords internal
#' @noRd
.warnDivePhases <- function(tally, control, frac = 0.5) {
  if (!length(tally)) return(invisible(NULL))
  cap <- function(txt) if (length(txt) > 10L)
    c(utils::head(txt, 10L), sprintf("(+%d more)", length(txt) - 10L)) else txt

  hit <- function(field) Filter(function(z) z$n_judged > 0L && z[[field]] / z$n_judged > frac, tally)
  say <- function(bad, limb, other) {
    if (!length(bad)) return(invisible(NULL))
    who <- cap(vapply(bad, function(z)
      sprintf("%s (%d/%d dives)", z$id, z[[paste0("no_", limb)]], z$n_judged), ""))
    tip <- if (identical(control$phase.method, "vertical.rate"))
      c("i" = "Widen {.code diveControl(phase.window = )} if the depth channel is noisy, or lower {.code rate.crit}. {.code diveControl(phase.method = \"prop.depth\")} splits on depth alone and always returns all three phases - at the cost of reporting a bottom phase on dives that have none.")
    else
      c("i" = "With {.code phase.method = \"prop.depth\"} this means the dives reach their deepest point at one end, which is what a record cut short looks like.")
    cli::cli_warn(c(
      "No {limb} phase was resolved in more than half the dives of {length(bad)} deployment{?s}, so {.field {other}} statistics there describe part of a dive.",
      "!" = "{who}", tip))
  }
  say(hit("no_descent"), "descent", "descent_duration_s")
  say(hit("no_ascent"),  "ascent",  "ascent_duration_s")
  invisible(NULL)
}

#' Raise the baseline-estimator cautions once per kind, naming the deployments they apply to.
#' @param risks Per-deployment risk records, each carrying `id`.
#' @param control The user's `diveControl()` object.
#' @param n_total Cohort size, for context in the message.
#' @keywords internal
#' @noRd
.warnDiveBaseline <- function(risks, control, n_total) {
  if (!length(risks)) return(invisible(NULL))
  cap <- function(txt) if (length(txt) > 10L)
    c(utils::head(txt, 10L), sprintf("(+%d more)", length(txt) - 10L)) else txt

  med <- Filter(function(r) isTRUE(r$median_at_risk), risks)
  if (length(med)) {
    who <- cap(vapply(med, function(r) sprintf("%s (%d%%)", r$id, round(100 * r$duty_cycle)), ""))
    cli::cli_warn(c(
      "The running median baseline sits inside the excursions for {length(med)} of {n_total} deployment{?s}, where they occupy more than half the record.",
      "!" = "{who}",
      "i" = "Use {.code diveControl(baseline.stat = \"quantile\")} for a duty cycle above ~50%."))
  }

  qua <- Filter(function(r) isTRUE(r$quantile_at_risk), risks)
  if (length(qua)) {
    who <- cap(vapply(qua, function(r) sprintf("%s (%.1f m/window)", r$id, r$drift_per_window_m), ""))
    cli::cli_warn(c(
      "The low-quantile baseline tracks the window edge rather than the local level for {length(qua)} of {n_total} deployment{?s}, whose baseline drifts within a window.",
      "!" = "{who}",
      "i" = "Use {.code diveControl(baseline.stat = \"median\")} on a drifting baseline."))
  }
  invisible(NULL)
}

# Geometric dive-shape classification ----

#######################################################################################################
# Optional geometric classification of retained dive profiles #########################################
#######################################################################################################

# Default shape rules do not use phase labels; bottom-scoped W explicitly uses the supplied phases.
# All preparation is local to classification: source depth, annotations and detection history survive.

.diveShapeResolution <- function(depth) {
  d2 <- diff(depth, differences = 2L)
  d2 <- d2[is.finite(d2)]
  noise <- if (length(d2)) stats::mad(d2) / sqrt(6) else 0
  quantum <- .diveQuantum(depth)
  max(3 * noise, if (is.finite(quantum)) 2 * quantum else 0, 0)
}

# Centred box average of a piecewise-linear profile, integrated in real time rather than sample count.
# Windows shorten at the endpoints; there is no zero padding or change to the original depth record.
.diveShapeSmooth <- function(z, t, window) {
  if (window <= 0) return(z)
  n <- length(z)
  dt <- diff(t)
  area <- c(0, cumsum(dt * (z[-n] + z[-1L]) / 2))
  integral <- function(at) {
    i <- pmax(1L, pmin(n - 1L, findInterval(at, t)))
    delta <- at - t[i]
    area[i] + z[i] * delta + (z[i + 1L] - z[i]) * delta^2 / (2 * dt[i])
  }
  lo <- pmax(t[1L], t - window / 2)
  hi <- pmin(t[n], t + window / 2)
  (integral(hi) - integral(lo)) / (hi - lo)
}

# A peak must have both a rise and a subsequent fall of at least the prominence criterion.
# This linear-time hysteretic peak finder suppresses nested fluctuations below that amplitude.
# Flat summits are represented by their temporal midpoint, not whichever sample appears first.
.diveShapePeaks <- function(z, t, prominence, separation) {
  n <- length(z)
  candidates <- integer(n)
  n_found <- 0L
  rising <- TRUE
  low <- z[1L]
  high <- z[1L]
  peak_start <- peak_end <- 1L
  for (i in seq.int(2L, n)) {
    if (rising) {
      if (z[i] > high) {
        high <- z[i]; peak_start <- peak_end <- i
      } else if (z[i] == high) {
        # Only extend a CONTIGUOUS flat summit. Equal-height returns after a shallow dip must not
        # place its midpoint in the intervening valley.
        if (peak_end == i - 1L) peak_end <- i
      } else if (high - z[i] >= prominence) {
        if (high - low >= prominence) {
          midpoint <- (t[peak_start] + t[peak_end]) / 2
          p <- peak_start + which.min(abs(t[peak_start:peak_end] - midpoint)) - 1L
          n_found <- n_found + 1L; candidates[n_found] <- p
        }
        rising <- FALSE; low <- z[i]
      }
    } else {
      if (z[i] < low) low <- z[i]
      else if (z[i] - low >= prominence) {
        rising <- TRUE; high <- z[i]; peak_start <- peak_end <- i
      }
    }
  }
  if (!n_found) return(integer(0))
  .diveShapeSeparatePeaks(candidates[seq_len(n_found)], z, t, separation)
}

.diveShapeSeparatePeaks <- function(candidates, z, t, separation) {
  n_found <- length(candidates)
  if (!n_found) return(integer(0))
  # Resolve successive temporal conflicts in favour of the taller peak (earlier on exact ties).
  kept <- integer(n_found); n_kept <- 0L
  for (p in candidates[seq_len(n_found)]) {
    while (n_kept > 0L && t[p] - t[kept[n_kept]] < separation &&
           z[p] > z[kept[n_kept]]) n_kept <- n_kept - 1L
    if (n_kept > 0L && t[p] - t[kept[n_kept]] < separation) next
    n_kept <- n_kept + 1L; kept[n_kept] <- p
  }
  kept[seq_len(n_kept)]
}

.classifyDiveShapeOne <- function(depth, baseline, tnum, direction, complete, control,
                                   resolution = 0, contiguous = TRUE, phase = NULL) {
  out <- list(dive_shape = NA_character_, dive_shape_status = "insufficient_samples",
              shape_broadness = NA_real_, shape_n_peaks = NA_integer_,
              shape_prominence_m = NA_real_)
  abstain <- function(status) { out$dive_shape_status <- status; out }
  if (!isTRUE(complete)) return(abstain("censored"))
  if (!isTRUE(contiguous)) return(abstain("noncontiguous"))
  n <- length(depth)
  if (n < control$min.samples) return(out)
  if (length(tnum) != n || any(!is.finite(tnum)) || any(diff(tnum) <= 0))
    return(abstain("invalid_time"))
  if (length(baseline) != n || any(!is.finite(baseline)))
    return(abstain("missing_reference"))
  ok <- is.finite(depth)
  if (mean(ok) < control$min.coverage) return(abstain("low_coverage"))
  if (sum(ok) < control$min.samples) return(out)
  # Missing endpoints conceal the opening or return limb; never extrapolate them.
  if (!ok[1L] || !ok[n]) return(abstain("insufficient_limbs"))
  t <- tnum - tnum[1L]
  dt <- stats::median(diff(t))
  gap <- control$max.gap %||% max(5, 3 * dt)
  if (any(diff(t[ok]) > gap)) return(abstain("gap"))

  # Only short, bracketed gaps reach here. Interpolate the residual, not separate depth/reference
  # channels, so a changing reference is represented consistently on the same timestamps.
  r <- depth - baseline
  if (!all(ok)) r <- stats::approx(t[ok], r[ok], xout = t, ties = "ordered")$y
  duration <- t[n]
  if (control$smooth.window > duration / 4) return(abstain("insufficient_resolution"))
  r <- .diveShapeSmooth(r, t, control$smooth.window)
  resolution <- max(resolution, control$min.peak.amplitude, .Machine$double.eps)

  # "both" is a configuration, not this dive's realised direction. Never fold positive and negative
  # departures with abs(): that can turn a crossing of the reference into a spurious W profile.
  if (identical(direction, "down")) sign <- 1
  else if (identical(direction, "up")) sign <- -1
  else if (identical(direction, "both")) {
    pos <- max(r); neg <- -min(r)
    if (min(pos, neg) > max(resolution, control$max.opposite.prop * max(pos, neg)))
      return(abstain("ambiguous_direction"))
    sign <- if (pos >= neg) 1 else -1
  } else {
    # Hand-labelled dives may have no detection history. Infer the dominant departure from the chord,
    # and abstain if both sides are substantial rather than silently choosing a mixed profile.
    chord <- r[1L] + (r[n] - r[1L]) * t / duration
    departure <- r - chord
    pos <- max(departure); neg <- -min(departure)
    if (min(pos, neg) > max(resolution, control$max.opposite.prop * max(pos, neg)))
      return(abstain("ambiguous_direction"))
    sign <- if (pos >= neg) 1 else -1
  }
  r <- sign * r
  span <- diff(range(r))
  if (span <= resolution) return(abstain("insufficient_resolution"))
  # The chord cannot substitute for an observed departure and return. Check both limbs BEFORE
  # detrending, independently of the detector's phase rule and shape_supported summary.
  peak <- max(r)
  limb <- max(resolution, control$min.limb.prop * span)
  if (peak - r[1L] < limb || peak - r[n] < limb)
    return(abstain("insufficient_limbs"))

  chord <- r[1L] + (r[n] - r[1L]) * t / duration
  z <- r - chord
  amplitude <- max(z)
  if (amplitude <= resolution) return(abstain("insufficient_resolution"))
  # Study-scale eligibility is separate from sensor resolution and internal-peak prominence.
  # Use the same prepared height that normalises broadness, not absolute depth or the raw range.
  if (!is.null(control$min.excursion.amplitude) && amplitude < control$min.excursion.amplitude)
    return(abstain("below_min_amplitude"))
  # Substantial movement below the endpoint chord is a complex profile, not a folded excursion.
  if (-min(z) > max(resolution, control$max.opposite.prop * amplitude)) {
    out$dive_shape <- "other"
    return(abstain("complex_profile"))
  }
  z <- pmax(0, z)
  broadness <- sum(diff(t) * (z[-n] + z[-1L]) / 2) / (duration * amplitude)
  relative <- control$peak.prominence * amplitude
  if (!is.null(control$peak.prominence.cap)) relative <- min(relative, control$peak.prominence.cap)
  prominence <- max(relative, resolution)
  separation <- max(control$min.peak.separation, 2 * dt)
  # Find full-profile peaks first: clipping to bottom would change the height and truncate boundary
  # peaks. Scope precedes separation so a nearby transit peak cannot suppress a valid bottom peak.
  peaks <- .diveShapePeaks(z, t, prominence, 0)
  if (!length(peaks)) return(abstain("insufficient_resolution"))
  if (identical(control$peak.scope, "bottom")) {
    if (length(phase) != n || anyNA(phase)) return(abstain("unresolved_phases"))
    phase <- as.character(phase)
    structure <- rle(phase)$values
    if (!identical(structure, c("descent", "ascent")) &&
        !identical(structure, c("descent", "bottom", "ascent")))
      return(abstain("unresolved_phases"))
    # A contiguous bottom means both peak centres and the complete intervening valley are in scope.
    # Their external opening/closing limbs can still establish full-profile peak prominence.
    peaks <- peaks[phase[peaks] == "bottom"]
  }
  peaks <- .diveShapeSeparatePeaks(peaks, z, t, separation)
  out$shape_broadness <- max(0, min(1, broadness))
  out$shape_n_peaks <- length(peaks)
  out$shape_prominence_m <- prominence
  out$dive_shape <- if (length(peaks) >= 2L) "W"
                    else if (broadness <= control$v.max.broadness) "V"
                    else if (broadness >= control$u.min.broadness) "U"
                    else "other"
  out$dive_shape_status <- if (out$dive_shape == "other") "intermediate" else "classified"
  out
}

# Only shape-enabled results carry this contract; default tables remain byte-for-byte compatible.
.diveShapeResult <- function(x, control) {
  if (!is.null(control))
    attr(x, "shape_classification") <- list(method = "profile_rules", version = 2L, control = control)
  structure(x, class = c("nautilus_dive_metrics", "data.frame"))
}
