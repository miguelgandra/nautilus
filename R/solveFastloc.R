#' Solve missing Wildlife Computers Fastloc snapshots
#'
#' Estimate positions from supported WC FastGPS code-phase measurements and GPS
#' broadcast ephemerides. Work on one deployment at a time and write accepted
#' fixes into the tag's ancillary position stream. Use [filterLocations()] to
#' screen the resulting positions.
#'
#' @param data A nautilus tag, list of tag datasets, or vector of `.rds` paths.
#' @param ephemeris Optional paths to local plain or gzip-compressed RINEX 3 GPS
#'   or mixed broadcast navigation files. Explicit files are the sole source
#'   when supplied. By default, use the cache and fetch missing dates from BKG.
#' @param offline Logical. With `ephemeris = NULL`, use only cached files if
#'   `TRUE`. The default is `FALSE`.
#' @param cache.dir Directory for downloaded broadcast files. Defaults to the
#'   `fastloc` subdirectory of the nautilus user cache.
#' @param seed Optional numeric vector of longitude and latitude in degrees,
#'   used as a coarse position. The default uses the stored deployment
#'   coordinates. Set an appropriate seed for captures far from deployment.
#' @param search.radius.km Horizontal search radius around the seed in km,
#'   greater than zero and at most 100. Defaults to 25.
#' @param height.m Fixed WGS84 ellipsoidal height in metres. Defaults to zero.
#' @param clock.window.s Half-width of the coarse UTC clock search in seconds,
#'   between zero and 120. Defaults to 30. Zero fixes the capture time after
#'   applying the exported time offset.
#' @param max.fit.residual.m Upper limit on the native post-fit code-range RMS
#'   in metres for accepting a candidate. Defaults to 75. This is a solver
#'   limit and uses a different scale from the WC residual.
#' @param mode `"fill_missing"` adds fixes for unsolved captures. `"compare"`
#'   fits eligible captures including those with existing fixes and stores
#'   native comparison fixes in metadata for review.
#' @param id.col Name of the deployment-identifier column (default `"ID"`).
#' @inheritParams filterLocations
#'
#' @details Supports the WC 15-bit Range encoding and GPS L1 C/A broadcast
#'   navigation messages. Range counts use 32 subdivisions per C/A chip, or
#'   32736 counts per millisecond. Counts outside 0 to 32735 are excluded from
#'   the fit. The solver searches for integer-millisecond code
#'   ambiguities within the stated position and clock bounds. It requires at
#'   least five distinct satellites with healthy, in-fit ephemerides and rejects
#'   unresolved competing solutions. It uses a fixed height and code phase for
#'   the fit. Signal, Doppler and CNR are retained with the raw observations.
#'   With at least six observations, a poorer fit may be retried after omitting
#'   one satellite. Scoring counts an omission as a residual twice the fit RMS
#'   limit. Candidates separated by more than 100 m or one second are treated
#'   as competing solutions when the gap in score is below 15 m or a quarter
#'   of the best score, whichever is greater.
#'
#'   Adopted solutions are `FastGPS` rows with `position_method = "native_fastloc"`
#'   and `residual_rms_m`. They can be used for position QC and inspection. Their
#'   `timing_eligible` flag is false pending known-position validation for use
#'   as sensor-time anchors. [importTagData()] stores the raw measurements in
#'   the tag. Raw snapshots, fit diagnostics and the navigation
#'   files used are accessible in `getTagMetadata(x)$ancillary$fastloc`.
#'   Captures represented in the active or previously rejected positions are
#'   treated as already solved. When a deployment start or recovery time is
#'   known, new solves are restricted to that deployment interval.
#'
#' @return A named list of tag datasets, or written `.rds` paths invisibly when
#'   `return.data = FALSE`. Deployments without stored captures are returned as
#'   supplied. Unresolvable captures and ephemeris gaps are recorded in diagnostics.
#' @seealso [filterLocations()], [getTagMetadata()]
#' @examples
#' \dontrun{
#' solved <- solveFastloc("deployment.rds", ephemeris = "daily-navigation.rnx.gz")
#' screened <- filterLocations(solved, min.satellites = 5)
#' getTagMetadata(screened[[1]])$ancillary$fastloc$diagnostics
#' }
#' @export
solveFastloc <- function(data, ephemeris = NULL, offline = FALSE,
                         cache.dir = file.path(tools::R_user_dir("nautilus", "cache"), "fastloc"),
                         seed = NULL, search.radius.km = 25, height.m = 0, clock.window.s = 30,
                         max.fit.residual.m = 75, mode = c("fill_missing", "compare"), id.col = "ID",
                         return.data = TRUE, output.dir = NULL, output.suffix = NULL,
                         compress = TRUE, verbose = "detailed") {
  .assert_string(cache.dir, "cache.dir")
  .assert_string(id.col, "id.col")
  .assert_flag(offline, "offline")
  .assert_flag(return.data, "return.data")
  .assert_dir(output.dir, "output.dir")
  .assert_string(output.suffix, "output.suffix", null_ok = TRUE)
  .assert_compress(compress)
  .assert_output(return.data, output.dir)
  .assert_number(search.radius.km, "search.radius.km", min = 0.001, max = 100)
  .assert_number(height.m, "height.m", min = -1000, max = 10000)
  .assert_number(clock.window.s, "clock.window.s", min = 0, max = .fastlocMaxClockWindow)
  .assert_number(max.fit.residual.m, "max.fit.residual.m", min = 1)
  mode <- match.arg(mode)
  lvl <- .verbosity(verbose)
  good_seed <- function(x) is.numeric(x) && length(x) == 2L && all(is.finite(x) & abs(x) <= c(180, 90))
  if (!is.null(seed) && !good_seed(seed)) .abort("{.arg seed} must contain a valid longitude and latitude.")
  if (!is.null(ephemeris) && (!is.character(ephemeris) || !length(ephemeris) || anyNA(ephemeris) ||
                              any(!file.exists(ephemeris) | dir.exists(ephemeris)))) {
    .abort("{.arg ephemeris} must contain paths to existing navigation files.")
  }
  r <- .resolveInput(data, id.col = id.col)
  nav_memo <- new.env(parent = emptyenv())
  if (missing(cache.dir) && is.null(ephemeris) && !offline) {
    on.exit(if (length(ls(nav_memo))) .fastlocTrimCache(cache.dir), add = TRUE)
  }
  nav_for <- function(utc, prn) {
    if (!is.null(ephemeris)) {
      if (is.null(nav_memo$local)) {
        nav_memo$local <- lapply(unique(ephemeris), function(path) {
          tryCatch(.fastlocNavFile(path, "local"), error = function(e) {
            list(issue = paste(basename(path), conditionMessage(e)))
          })
        })
      }
      return(nav_memo$local)
    }
    get_day <- function(day, mixed = FALSE) {
      key <- paste(day, mixed)
      if (is.null(nav_memo[[key]])) nav_memo[[key]] <- .fastlocGetNav(day, cache.dir, offline, mixed)
      result <- nav_memo[[key]]
      if (!is.null(result$issue)) result$issue <- paste(day, result$issue)
      result
    }
    combine <- function(files) data.table::rbindlist(lapply(files, `[[`, "nav"))
    gps <- .fastlocGpsTime(utc)
    covered <- function(files) (nrow(.fastlocSelectNav(combine(files), prn, gps, clock.window.s)) %||% 0L) >= 5L
    day <- as.Date(utc, tz = "UTC")
    files <- list(get_day(day))
    if (covered(files)) return(files)
    # A previous or next daily file can contain an in-fit broadcast issue
    # around midnight. Avoid fetching intervening dates in sparse datasets.
    adjacent <- unique(as.Date(utc + c(-1, 1) * (7200 + clock.window.s), tz = "UTC"))
    adjacent <- adjacent[adjacent != day]
    for (j in seq_along(adjacent)) files <- c(files, list(get_day(adjacent[j])))
    if (!covered(files) && !is.null(files[[1L]]$nav) && grepl("_GN\\.rnx\\.gz$", files[[1L]]$info$path)) {
      files <- c(files, list(get_day(day, mixed = TRUE)))
    }
    files
  }

  results <- saved <- vector("list", r$n)
  for (i in seq_len(r$n)) {
    x <- r$get(i, writable = TRUE)
    meta <- .getMeta(x)
    id <- r$ids[i]
    fastloc <- meta$ancillary$fastloc
    if (is.null(fastloc)) {
      if (lvl >= 1L) cli::cli_text("{id}: no stored Fastloc snapshots.")
      saved[i] <- list(.saveOutput(x, id, output.dir, output.suffix, compress))
      if (return.data) results[[i]] <- x
      next
    }
    start <- meta$deployment$datetime %||% .POSIXct(NA_real_, "UTC")
    end <- meta$deployment$recovery_datetime %||% .POSIXct(NA_real_, "UTC")
    position_seed <- seed %||% c(meta$deployment$lon, meta$deployment$lat)
    frame <- if (good_seed(position_seed)) .fastlocFrame(position_seed, height.m) else NULL
    positions <- .tagPositions(x)
    occupied <- c(positions$snapshot_id, meta$ancillary$positions$rejected$snapshot_id)
    source <- meta$ancillary$wc_import$snapshot_file %||% NA_character_
    result <- .fastlocProcess(fastloc, occupied, source, start, end, frame, nav_for,
                              search.radius.km * 1000, clock.window.s, max.fit.residual.m, mode)
    if (mode == "fill_missing" && nrow(result$fixes)) {
      if (is.null(positions$timing_eligible)) positions$timing_eligible <- rep(TRUE, nrow(positions))
      if (is.null(meta$ancillary$positions)) meta$ancillary$positions <- list(source = "nautilus Fastloc")
      joined <- data.table::rbindlist(list(positions, result$fixes), fill = TRUE)
      meta$ancillary$positions$data <- as.data.frame(joined[order(joined$datetime), ])
    }
    previous_row <- match(result$diagnostics$snapshot_id, fastloc$diagnostics$snapshot_id)
    retained <- which(result$diagnostics$status == "already_solved" & !is.na(previous_row))
    if (length(retained)) {
      for (field in c("candidates", "satellites")) {
        result$diagnostics[[field]][retained] <- fastloc$diagnostics[[field]][previous_row[retained]]
      }
    }
    fastloc$diagnostics <- result$diagnostics
    fastloc$ephemeris <- as.data.frame(unique(data.table::rbindlist(
      list(fastloc$ephemeris, result$ephemeris), fill = TRUE)))
    if (mode == "compare") fastloc$comparisons <- result$fixes
    meta$ancillary$fastloc <- fastloc
    meta <- .appendProcessing(meta, "solveFastloc", mode = mode, seed = position_seed,
                              search_radius_km = search.radius.km, height_m = height.m,
                              clock_window_s = clock.window.s, max_fit_residual_m = max.fit.residual.m,
                              solved = nrow(result$fixes), pending = result$n_pending, ephemeris = result$ephemeris)
    x <- .restoreMeta(x, meta)
    if (lvl >= 1L) cli::cli_text("{id}: {nrow(result$fixes)} native fix(es), {result$n_pending} capture(s) awaiting a fix.")
    saved[i] <- list(.saveOutput(x, id, output.dir, output.suffix, compress))
    if (return.data) results[[i]] <- x
  }
  .collectOutput(results, saved, return.data, r$ids)
}

.fastlocProcess <- function(fastloc, occupied, source, start, end, frame, nav_for, radius, window, max_rms, mode) {
  snapshots <- fastloc$snapshots
  n <- nrow(snapshots)
  already_solved <- snapshots$snapshot_id %in% occupied
  diagnostics <- data.frame(snapshot_id = snapshots$snapshot_id, status = rep("pending", n),
                            ephemeris_issue = rep(NA_character_, n))
  diagnostics$candidates <- diagnostics$satellites <- vector("list", n)
  fixes <- ephemeris <- vector("list", n)
  if (mode == "fill_missing") diagnostics$status[already_solved] <- "already_solved"
  diagnostics$status[diagnostics$status == "pending" & snapshots$ambiguous] <- "ambiguous_capture"
  for (i in which(diagnostics$status == "pending")) {
    t <- snapshots$clock_input[i]
    if (!is.finite(as.numeric(t)) || t < as.POSIXct("1980-01-06", tz = "UTC")) {
      diagnostics$status[i] <- "invalid_clock"
      next
    }
    if (isTRUE(t < start) || isTRUE(t > end)) {
      diagnostics$status[i] <- "outside_deployment"
      next
    }
    if (!isTRUE(snapshots$range_bits[i] == 15)) {
      diagnostics$status[i] <- "unsupported_range_bits"
      next
    }
    if (is.null(frame)) {
      diagnostics$status[i] <- "missing_seed"
      next
    }
    sats <- fastloc$measurements[list(snapshots$snapshot_id[i]), on = "snapshot_id", nomatch = NULL]
    valid <- sats[sats$prn %in% 1:32 & is.finite(sats$range) & sats$range >= 0 &
                    sats$range < .fastlocRangeCounts & sats$range == floor(sats$range), ]
    phase_pairs <- unique(valid[, c("prn", "range"), with = FALSE])
    conflicts <- phase_pairs$prn[duplicated(phase_pairs$prn)]
    valid <- valid[!valid$prn %in% conflicts & !duplicated(valid$prn), ]
    if (nrow(valid) < 5L) {
      diagnostics$status[i] <- "too_few_satellites"
      next
    }
    nav <- nav_for(t, valid$prn)
    ephemeris[[i]] <- data.table::rbindlist(lapply(nav, `[[`, "info"))
    result <- .fastlocSolveSnapshot(valid, .fastlocGpsTime(t), data.table::rbindlist(lapply(nav, `[[`, "nav")),
                                    frame, radius, window, max_rms)
    diagnostics$status[i] <- result$status
    diagnostics$ephemeris_issue[i] <- paste(unique(unlist(lapply(nav, `[[`, "issue"))), collapse = "; ")
    diagnostics$candidates[i] <- list(result$candidates)
    nav_match <- match(sats$prn, result$coverage$prn)
    diagnostics$satellites[i] <- list(data.frame(
      prn = sats$prn, used = sats$prn %in% result$fit$prn,
      residual_m = result$fit$residual[match(sats$prn, result$fit$prn)] %||% rep(NA_real_, nrow(sats)),
      has_ephemeris = !is.na(nav_match),
      ephemeris_toe_gps = result$coverage$toe_gps[nav_match] %||% rep(NA_real_, nrow(sats)),
      ephemeris_md5 = result$coverage$ephemeris_md5[nav_match] %||% rep(NA_character_, nrow(sats))))
    if (result$status != "solved") next
    fit <- result$fit
    solution_time <- .fastlocUtcTime(.fastlocGpsTime(t) + fit$clock)
    if (is.na(solution_time)) {
      diagnostics$status[i] <- "utc_leap_second"
      next
    }
    used <- length(fit$prn)
    recorded <- length(unique(sats$prn))
    fixes[[i]] <- data.frame(snapshot_id = snapshots$snapshot_id[i], position_method = "native_fastloc",
      datetime = solution_time, type = "FastGPS", lon = result$receiver$lon, lat = result$receiver$lat,
      quality = as.character(used), capture_datetime = snapshots$capture_datetime[i],
      solution_datetime = solution_time, time_offset_s = snapshots$time_offset_s[i],
      time_error_s = if (window > 0) fit$clock else NA_real_, clock_uncertainty_s = fit$time_se,
      residual = NA_real_, residual_rms_m = fit$rms, satellites_recorded = recorded,
      bad_sats = recorded - used, satellites_used = used, clock_basis = "native_solution_utc",
      timing_eligible = FALSE, source_file = source)
  }
  resolved <- c("outside_deployment", if (mode == "fill_missing") "solved")
  pending <- sum(!already_solved & !diagnostics$status %in% resolved)
  list(fixes = as.data.frame(data.table::rbindlist(fixes)), diagnostics = diagnostics, n_pending = pending,
       ephemeris = as.data.frame(unique(data.table::rbindlist(ephemeris))))
}
