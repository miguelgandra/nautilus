# Shared dashboard drawing and synchronized frame state.

#' Configure a world camera for an overlay panel
#'
#' @param azimuth Bearing from the subject towards the camera, in degrees clockwise from north.
#'   The default is 30. Values wrap at 360 degrees.
#' @param elevation Angle above the horizontal in degrees, from 0 (side view) to 90 (top view).
#'   The default is 15.
#' @return A validated `nautilus_overlay_camera` list.
#' @seealso [overlayTrajectoryControl()], [renderOverlayVideo()]
#' @export
overlayCameraControl <- function(azimuth = 30, elevation = 15) {
  .assert_number(azimuth, "azimuth")
  .assert_number(elevation, "elevation", min = 0, max = 90)
  structure(list(azimuth = azimuth %% 360, elevation = elevation), class = "nautilus_overlay_camera")
}

#' Configure an oblique pseudo-trajectory panel
#'
#' @param camera An [overlayCameraControl()] object or a named list of its arguments.
#' @param follow.heading Rotate the camera to 180 degrees behind the interpolated heading.
#'   Missing headings hold the last angle. The configured azimuth supplies the initial angle.
#' @param color.by Exact name of a numeric column in the sensor data, or `NULL` for one trail color.
#'   For example, `"depth"` uses the measured depth and `"pseudo_depth"` uses the path's depth.
#' @param show.legend Show the color scale when the trail has a varying color mapping.
#' @param reference.depth Reference grid depth in metres, at least as deep as the path.
#'   `"auto"` places it just below the path. `NULL` hides the grid.
#' @param reference.marker `"footprint"` (default), `"drop-line"`, or `"none"`. Controls
#'   how the current position is marked on the grid.
#' @param show.cardinal.labels Draw N, S, E and W flat on the grid, with North in muted red.
#'   Requires a reference grid and `systemfonts` (1.2.0 or later).
#' @details
#' Pass the result as `trajectory.view` to [renderOverlayVideo()]. The camera uses equal
#' spatial scales before projection. Past movement is drawn solid and upcoming movement is
#' faint and solid. A window for `pseudo_trajectory` limits both trails without changing the
#' camera framing, grid, or clip-wide color scale. Where geometry is valid but a color value is
#' missing, the corresponding segment uses a neutral tone.
#' @return A validated `nautilus_overlay_trajectory` list.
#' @seealso [overlayCameraControl()], [renderOverlayVideo()]
#' @export
overlayTrajectoryControl <- function(camera = overlayCameraControl(), follow.heading = FALSE,
                                     color.by = NULL, show.legend = TRUE, reference.depth = "auto",
                                     reference.marker = c("footprint", "drop-line", "none"),
                                     show.cardinal.labels = FALSE) {
  camera <- .as_control(camera, overlayCameraControl, "nautilus_overlay_camera", "camera")
  .assert_flag(follow.heading, "follow.heading")
  if (!is.null(color.by)) {
    .assert_string(color.by, "color.by")
    if (!nzchar(color.by)) .abort("{.arg color.by} must name a numeric column.")
  }
  .assert_flag(show.legend, "show.legend")
  if (!identical(reference.depth, "auto"))
    .assert_number(reference.depth, "reference.depth", null_ok = TRUE)
  reference.marker <- match.arg(reference.marker)
  .assert_flag(show.cardinal.labels, "show.cardinal.labels")
  if (show.cardinal.labels && is.null(reference.depth))
    .abort("{.arg show.cardinal.labels} requires a reference grid.")
  structure(list(camera = camera, follow.heading = follow.heading, color.by = color.by,
                 show.legend = show.legend, reference.depth = reference.depth,
                 reference.marker = reference.marker, show.cardinal.labels = show.cardinal.labels),
            class = "nautilus_overlay_trajectory")
}


# .drawPreparedOverlayDashboard
.drawPreparedOverlayDashboard <- function(fd, clip, current.time, theme,
    caption, candidates, plan, context, model, motion) {
    theme <- .completeOverlayTheme(theme)
    if (plan$dashboard == "validation") {
        if (isTRUE(plan$wide))
            graphics::layout(rbind(c(1, 2), c(1, 3), c(4, 4)), widths = c(0.44, 0.56), heights = c(1, 1, 0.2))
        else
            graphics::layout(matrix(1:4, ncol = 1L), heights = c(2.8, 1.3, 1.2, 0.5))
        op <- graphics::par(bg = theme$canvas, mar = c(1, 1, 2.2, 1), oma = c(0, 0, 0.3, 0))
        on.exit(graphics::par(op), add = TRUE)
        .drawPreparedAttitudeModel(fd, theme, model, NULL, show.heading = FALSE)
        graphics::par(mar = c(1.6, 3.2, 2, 1))
        .drawTriTrace(clip, current.time, plan$windows[["gyroscope"]], c("gx", "gy", "gz"), c("Roll Rate", "Pitch Rate",
            "Yaw Rate"), "Gyroscope (Body)", theme, fd, context$max.gap)
        graphics::par(mar = c(1.6, 3.2, 2.7, 1))
        .drawSeriesPanel(clip, current.time, plan$windows[["depth"]], "depth", "Depth", "m", fd$depth, theme, invert = TRUE,
            fill = "#1f4e8c", max.gap = context$max.gap)
        graphics::par(mar = c(0, 0, 0, 0))
        .drawCaption(fd$datetime, caption, theme, plan$playback.label)
        return(invisible(NULL))
    }
    if (plan$dashboard == "validation-compare") {
        n <- nrow(candidates)
        pal <- .candidatePalette(n)
        show.header <- !isTRUE(theme$standalone) || (!is.null(caption) && nzchar(caption))
        mat <- rbind(seq_len(n), rep(n + 1L, n), rep(n + 2L, n))
        heights <- c(2.7, 1, 0.32)
        if (show.header) {
            mat <- rbind(1L, mat + 1L)
            heights <- c(0.55, heights)
        }
        graphics::layout(mat, heights = heights)
        op <- graphics::par(bg = theme$canvas, oma = c(0, 0, 0.3, 0))
        on.exit(graphics::par(op), add = TRUE)
        if (show.header) {
            graphics::par(mar = c(0, 1, 0, 1))
            .drawHeader(caption, theme)
        }
        graphics::par(mar = c(1, 1, 2.4, 1))
        for (i in seq_len(n)) .drawPreparedAttitudeModel(fd, theme, model, NULL, label = candidates$label[i],
            body.col = pal[i], show.heading = FALSE, pitch.col = candidates$pitch[i], roll.col = candidates$roll[i])
        graphics::par(mar = c(1.6, 3.2, 2.7, 1))
        .drawSeriesPanel(clip, current.time, plan$windows[["depth"]], "depth", "Depth", "m", fd$depth, theme, invert = TRUE,
            fill = "#1f4e8c", max.gap = context$max.gap)
        graphics::par(mar = c(0, 0, 0, 0))
        .drawTimestamp(fd$datetime, theme, plan$playback.label)
        return(invisible(NULL))
    }
    draw.module <- function(metric) .drawMetricModule(metric, fd, clip, current.time, theme, plan, context,
        model, motion)
    metrics <- plan$metrics
    if (plan$dashboard == "ribbon") {
        n <- length(metrics)
        graphics::layout(rbind(seq_len(n), rep(n + 1L, n)), heights = c(1, 0.22))
        op <- graphics::par(bg = theme$canvas, oma = c(0, 0, if (isTRUE(theme$standalone)) 0.4 else 0, 0))
        on.exit(graphics::par(op), add = TRUE)
        for (metric in metrics) draw.module(metric)
        graphics::par(mar = c(0, 0, 0, 0))
        .drawTimestamp(fd$datetime, theme, plan$playback.label)
        return(invisible(NULL))
    }
    layout <- context$layout
    groups <- layout$groups
    mat <- rbind(layout$mat, length(metrics) + 1L)
    timestamp.height <- if (isTRUE(theme$standalone)) sum(layout$heights) * 0.065 else 0.22
    heights <- c(layout$heights, timestamp.height)
    gap <- isTRUE(theme$overlay) && plan$dashboard == "general"
    if (gap) {
        mat <- rbind(mat, length(metrics) + 2L)
        heights <- c(heights, 0.34)
    }
    graphics::layout(mat, widths = layout$widths, heights = heights)
    op <- graphics::par(bg = theme$canvas, oma = c(0, 0, 0.3, 0))
    on.exit(graphics::par(op), add = TRUE)
    for (i in seq_along(groups$metrics)) for (metric in groups$metrics[[i]]) {
        if (groups$tiles[i])
            .drawMetricTile(metric, fd, theme)
        else draw.module(metric)
    }
    graphics::par(mar = if (isTRUE(theme$standalone)) rep(0, 4) else c(0, 3.1, 0, 0.8))
    .drawTimestamp(fd$datetime, theme, plan$playback.label)
    if (gap) {
        graphics::par(mar = c(0, 0, 0, 0))
        .drawTransparentSpacer()
    }
    invisible(NULL)
}

# Detect dropouts from the full supplied record, independently of the clip or frame rate.
.overlayGapLimit <- function(data) {
  step <- diff(as.numeric(data$datetime))
  step <- step[is.finite(step) & step > 0]
  sensors <- .getMeta(data)$sensors
  rate <- c(sensors$sampling_hz_processed, sensors$sampling_hz_original)
  rate <- rate[is.finite(rate) & rate > 0]
  # With two observed intervals, keep the short cadence rather than averaging it with a dropout.
  typical <- if (length(rate)) 1 / rate[1L] else if (length(step))
    stats::quantile(step, 0.5, type = 1, names = FALSE) else 0
  3 * typical
}

.overlaySegments <- function(datetime, valid, max.gap) {
  if (!length(valid)) return(integer())
  cumsum(c(TRUE, !head(valid, -1L) | !tail(valid, -1L) | diff(as.numeric(datetime)) > max.gap))
}

# .interpolateOverlayColumn
.interpolateOverlayColumn <- function(t, x, at, max.gap, circular = FALSE) {
    out <- rep(NA_real_, length(at))
    i <- findInterval(at, t)
    inside <- i > 0L & i <= length(t)
    exact <- inside & at == t[pmax(1L, i)]
    out[exact] <- x[i[exact]]
    between <- which(inside & !exact & i < length(t))
    if (length(between)) {
        left <- i[between]
        right <- left + 1L
        ok <- t[right] - t[left] <= max.gap & is.finite(x[left]) & is.finite(x[right])
        between <- between[ok]
        left <- left[ok]
        right <- right[ok]
        delta <- x[right] - x[left]
        if (circular)
            delta <- (delta + 180)%%360 - 180
        out[between] <- x[left] + delta * (at[between] - t[left])/(t[right] - t[left])
    }
    out[!is.finite(out)] <- NA_real_
    out
}

# .prepareOverlayFrameState
.prepareOverlayFrameState <- function(data, frame.times, motion = NULL, max.gap = .overlayGapLimit(data),
    pitch.cols = "pitch", roll.cols = "roll") {
    .assert_columns(data, "datetime", "data")
    t <- as.numeric(data$datetime)
    at <- as.numeric(frame.times)
    if (!inherits(data$datetime, "POSIXct") || !length(t) || any(!is.finite(t)) || any(diff(t) <= 0))
        .abort("Sensor timestamps must be finite POSIXct values in strictly increasing order; resolve duplicate timestamps first.")
    if (!inherits(frame.times, "POSIXct") || any(!is.finite(at)))
        .abort("Frame times must be finite POSIXct values.")
    rows <- findInterval(at, t)
    frames <- data.table::data.table(datetime = frame.times)
    angle.cols <- intersect(unique(c(pitch.cols, roll.cols, "heading")), names(data))
    for (col in angle.cols) {
        if (!is.numeric(data[[col]]))
            .abort("Orientation column {.val {col}} must be numeric.")
        value <- .interpolateOverlayColumn(t, data[[col]], at, max.gap, circular = col %in% c(roll.cols,
            "heading"))
        if (col == "heading")
            value <- value%%360
        else if (col %in% roll.cols)
            value <- (value + 180)%%360 - 180
        data.table::set(frames, j = col, value = value)
    }
    phase <- strength <- frequency <- rep(0, length(at))
    status <- rep(if (is.null(motion)) "disabled" else "unavailable", length(at))
    if (!is.null(motion)) {
        f <- data[[motion$columns[1]]]
        a <- data[[motion$columns[2]]]
        swimming <- if ("tbf_swimming" %in% names(data))
            data$tbf_swimming
        else rep(NA, length(t))
        valid <- is.finite(f) & f > 0 & is.finite(a) & a >= 0 & (is.na(swimming) | swimming)
        step <- c(0, diff(t))
        continuation <- valid & c(FALSE, utils::head(valid, -1L)) & step <= max.gap
        increments <- rep(0, length(t))
        k <- which(continuation)
        increments[k] <- pi * (f[k - 1L] + f[k]) * step[k]
        cumulative <- cumsum(increments)
        starts <- which(valid & !continuation)
        segment <- cumsum(valid & !continuation)
        sample.phase <- rep(NA_real_, length(t))
        if (length(starts))
            sample.phase[valid] <- motion$phase.offset + cumulative[valid] - cumulative[starts[segment[valid]]]
        inside <- rows > 0L & at <= utils::tail(t, 1L)
        j <- which(inside)
        if (length(j)) {
            left <- rows[j]
            exact <- at[j] == t[left]
            right <- pmin(left + 1L, length(t))
            supported <- valid[left] & (exact | (right > left & continuation[right]))
            glide <- !is.na(swimming[left]) & !swimming[left] & (exact | (right > left & t[right] - t[left] <=
                max.gap & !is.na(swimming[right]) & !swimming[right]))
            status[j[glide]] <- "gliding"
            j <- j[supported]
            left <- left[supported]
            right <- right[supported]
            dt <- at[j] - t[left]
            span <- t[right] - t[left]
            slope <- ifelse(span > 0, (f[right] - f[left])/span, 0)
            slope[dt == 0] <- 0
            phase[j] <- sample.phase[left] + 2 * pi * (f[left] * dt + 0.5 * slope * dt^2)
            fraction <- ifelse(span > 0, dt/span, 0)
            amp <- a[left]
            interp <- dt > 0
            amp[interp] <- a[left[interp]] + fraction[interp] * (a[right[interp]] - a[left[interp]])
            strength[j] <- pmin(1, pmax(0, amp/motion$amplitude.reference))
            frequency[j] <- f[left] + slope * dt
            status[j] <- "estimated"
        }
    }
    frames[, `:=`(.motion.phase = phase, .motion.strength = strength, .motion.frequency = frequency,
        .motion.status = status)]
    inside.gap <- which(rows > 0L & rows < length(t) & at > t[pmax(1L, rows)])
    rows[inside.gap[diff(t)[rows[inside.gap]] > max.gap]] <- 0L
    rows[at > tail(t, 1L)] <- 0L
    list(frames = frames, rows = rows, angle.columns = angle.cols, motion = motion)
}

# .overlayFrameData
.overlayFrameData <- function(state, i, data) {
    row <- state$rows[i]
    fd <- if (row > 0L)
        as.list(data[row])
    else as.list(data[NA_integer_])
    frame <- as.list(state$frames[i])
    for (name in names(frame)) fd[[name]] <- frame[[name]]
    fd
}

# .checkOverlayMotionRate
.checkOverlayMotionRate <- function(state, dashboard.fps, video.fps = NULL) {
    if (is.null(state$motion) || state$motion$max.angle == 0)
        return(invisible(NULL))
    f <- state$frames$.motion.frequency
    if (!any(f > 0))
        return(invisible(NULL))
    rate <- min(dashboard.fps, video.fps)
    peak <- max(f)
    if (rate <= 2 * peak)
        cli::cli_warn("Schematic motion is undersampled: the effective {rate} fps does not exceed twice the maximum {round(peak, 2)} Hz beat frequency.")
    else if (rate < 8 * peak) {
        hint <- if (is.null(video.fps)) "Increase {.arg dashboard.fps} for smoother motion." else
            "Increase {.arg dashboard.fps} and use a sufficiently fast source video for smoother motion."
        cli::cli_warn(c("Schematic motion has fewer than eight frames per fastest beat.", i = hint))
    }
    invisible(NULL)
}




################################################################################
# Dashboards (internal) ########################################################
################################################################################

#' Registry of presentation modules and their data contracts.
#' @keywords internal
#' @noRd
.overlayMetricRegistry <- function() {
  list(
    orientation       = list(columns = c("heading", "pitch", "roll"), type = "orientation",
                             label = "Orientation", unit = "", colour = "#ff453a", window = NA_real_),
    heading           = list(columns = "heading", type = "dial", label = "Heading", unit = "\u00b0",
                             colour = "#ff453a", window = NA_real_),
    pitch             = list(columns = "pitch", type = "dial", label = "Pitch", unit = "\u00b0",
                             colour = "#34c8c8", window = NA_real_),
    roll              = list(columns = "roll", type = "dial", label = "Roll", unit = "\u00b0",
                             colour = "#34c8c8", window = NA_real_),
    depth             = list(columns = "depth", type = "depth", label = "Depth", unit = "m",
                             colour = "#0a84ff", window = 600),
    vedba             = list(columns = "vedba", type = "vedba", label = "VeDBA", unit = "g",
                             colour = "#ffd60a", window = 60),
    vertical_velocity = list(columns = "vertical_velocity", type = "vertical_velocity",
                             label = "Vertical Velocity", unit = "m/s", colour = "#ff9f0a",
                             window = 60),
    paddle_speed      = list(columns = "paddle_speed", type = "series", label = "Paddle Speed",
                             unit = "m/s", colour = "#30d158", window = 60),
    paddle_freq       = list(columns = "paddle_freq", type = "series", label = "Paddle Frequency",
                             unit = "Hz", colour = "#64d2ff", window = 60),
    tbf_hz_peaks      = list(columns = "tbf_hz_peaks", type = "series", label = "Beat Frequency (Peaks)",
                             unit = "Hz", colour = "#bf5af2", window = 60),
    tbf_hz_wavelet    = list(columns = "tbf_hz_wavelet", type = "series", label = "Beat Frequency (Wavelet)",
                             unit = "Hz", colour = "#af52de", window = 60),
    pseudo_trajectory = list(columns = c("pseudo_lon", "pseudo_lat", "pseudo_depth"),
                             type = "trajectory", label = "3D Reconstructed Trajectory", unit = "m",
                             colour = "#30d158", window = 240)
  )
}


#' Resolve a dashboard preset, orientation representation and per-module windows.
#' @keywords internal
#' @noRd
.resolveDashboardPlan <- function(dashboard, metrics = NULL, orientation.display = "model",
                                  orientation.model = "blue_shark", metric.windows = NULL,
                                  trajectory.view = NULL) {
  presets <- list(
    general  = c("orientation", "depth", "vedba", "vertical_velocity"),
    compact  = c("orientation", "depth", "vedba"),
    expanded = c("pseudo_trajectory", "orientation", "depth", "vedba", "vertical_velocity"),
    ribbon   = c("depth", "vedba", "vertical_velocity"),
    focus    = c("depth", "orientation", "vedba", "vertical_velocity"),
    validation = character(), `validation-compare` = character()
  )
  validation <- dashboard %in% c("validation", "validation-compare")
  if (is.null(metrics)) metrics <- presets[[dashboard]]
  if (!validation && (!is.character(metrics) || !length(metrics) || anyNA(metrics) || any(!nzchar(metrics))))
    .abort("{.arg metrics} must be a non-empty character vector of module names.")

  registry <- .overlayMetricRegistry()
  unknown <- setdiff(metrics, names(registry))
  if (length(unknown))
    .abort(c("Unknown dashboard {cli::qty(unknown)}module{?s}: {.val {unknown}}.",
             i = "Choose from {.val {names(registry)}}."))
  if (orientation.display == "dials")
    metrics <- unlist(lapply(metrics, function(x) if (x == "orientation") c("heading", "pitch", "roll") else x),
                      use.names = FALSE)
  if (anyDuplicated(metrics))
    .abort("{.arg metrics} resolves to duplicated modules: {.val {unique(metrics[duplicated(metrics)])}}.")
  if (dashboard == "ribbon" && length(metrics) > 4L)
    .abort("The {.val ribbon} dashboard supports at most four modules.")

  defaults <- c(vapply(registry, function(module) module$window, numeric(1)), gyroscope = 60)
  displayed <- switch(dashboard,
    validation = c("depth", "gyroscope"), `validation-compare` = "depth",
    focus = metrics[1L], metrics)
  windows <- defaults[intersect(displayed, names(defaults)[is.finite(defaults)])]
  if (!is.null(trajectory.view) && "pseudo_trajectory" %in% names(windows))
    windows[["pseudo_trajectory"]] <- Inf
  if (!is.null(metric.windows)) {
    if (!is.numeric(metric.windows) || !is.null(dim(metric.windows)) || !length(metric.windows) ||
        any(!is.finite(metric.windows)) || any(metric.windows <= 0))
      .abort("{.arg metric.windows} must contain positive finite durations in seconds.")
    keys <- names(metric.windows)
    if (is.null(keys)) {
      if (length(metric.windows) != 1L)
        .abort("Supply one unnamed duration or a named vector in {.arg metric.windows}.")
      if (!length(windows)) cli::cli_warn("Ignoring {.arg metric.windows} because the dashboard has no time windows.")
      windows[] <- metric.windows
    } else {
      if (anyNA(keys) || any(!nzchar(keys)) || anyDuplicated(keys))
        .abort("{.arg metric.windows} names must be nonempty and unique.")
      bad <- setdiff(keys, names(defaults)[is.finite(defaults)])
      if (length(bad))
        .abort("{.arg metric.windows} names must identify scrolling modules: {.val {bad}} does not.")
      unused <- setdiff(keys, names(windows))
      if (length(unused)) cli::cli_warn("Ignoring {.arg metric.windows} for undisplayed windows: {.val {unused}}.")
      used <- intersect(keys, names(windows))
      windows[used] <- metric.windows[used]
    }
  }
  list(dashboard = dashboard, metrics = metrics, windows = windows, orientation.display = orientation.display,
       orientation.model = orientation.model, trajectory.view = trajectory.view)
}


#' Columns a given dashboard requires (alongside `datetime`).
#' @keywords internal
#' @noRd
.dashboardColumns <- function(dashboard, candidates = NULL, metrics = NULL, orientation.display = "model") {
  if (dashboard == "validation") return(c("datetime", "depth", "pitch", "roll"))
  if (dashboard == "validation-compare")
    return(c("datetime", "depth", unique(c(candidates$pitch, candidates$roll))))
  if (is.null(metrics))
    metrics <- .resolveDashboardPlan(dashboard, orientation.display = orientation.display)$metrics
  registry <- .overlayMetricRegistry()
  unique(c("datetime", unlist(lapply(metrics, function(x) registry[[x]]$columns), use.names = FALSE)))
}


#' Prepare display-only smoothers, stable scales and projected trajectory geometry once per clip.
#' @keywords internal
#' @noRd
.prepareOverlayContext <- function(clip, plan, limits = NULL, max.gap = .overlayGapLimit(clip)) {
  clip <- data.table::copy(clip)
  if ("vedba" %in% plan$metrics) {
    hz <- .estimateHz(clip$datetime)
    n <- min(nrow(clip), if (is.finite(hz)) max(1L, as.integer(round(hz))) else 1L)
    values <- clip$vedba
    valid <- is.finite(values)
    groups <- split(which(valid), .overlaySegments(clip$datetime, valid, max.gap)[valid])
    smooth <- values
    for (group in groups) {
      if (length(group) >= n) {
        smoothed <- data.table::frollmean(values[group], n = n, align = "center")
        use <- is.finite(smoothed)
        smooth[group[use]] <- smoothed[use]
      }
    }
    clip[, (".overlay_vedba") := smooth]
  }

  scalar <- intersect(plan$metrics, c("depth", "vedba", "vertical_velocity", "paddle_speed",
                                      "paddle_freq", "tbf_hz_peaks", "tbf_hz_wavelet"))
  ranges <- setNames(vector("list", length(scalar)), scalar)
  for (metric in scalar) {
    values <- if (metric == "vedba" && ".overlay_vedba" %in% names(clip)) clip$.overlay_vedba else clip[[metric]]
    ranges[[metric]] <- .overlayRange(values, metric)
  }
  trajectory <- if ("pseudo_trajectory" %in% plan$metrics) {
    if (is.null(plan$trajectory.view)) .preparePseudoTrajectory(clip, max.gap) else
      .prepareObliqueTrajectory(clip, plan$trajectory.view, limits, max.gap)
  }
  layout <- if (plan$dashboard %in% c("general", "compact", "expanded", "focus"))
    .presentationLayout(plan)
  list(clip = clip, ranges = ranges, trajectory = trajectory, layout = layout, max.gap = max.gap)
}


#' Plan the module grid once per clip. Six slots accommodate single modules, pairs and trios.
#' @keywords internal
#' @noRd
.presentationLayout <- function(plan) {
  groups <- .presentationGroups(plan$metrics, plan$dashboard)
  rows <- groups$metrics
  ids <- split(seq_along(plan$metrics), rep(seq_along(rows), lengths(rows)))
  mat <- do.call(rbind, lapply(ids, function(row) rep(row, each = 6L / length(row))))
  widths <- rep(1, ncol(mat))
  heights <- vapply(rows, function(row) max(vapply(row, .moduleHeight, numeric(1))), numeric(1))
  heights[groups$tiles] <- if (isTRUE(plan$standalone)) 0.45 else 0.72

  # On a wide canvas give leading models and tracks their own column. Repeated
  # layout IDs span rows so the two columns can have different module counts.
  visuals <- c("orientation", "pseudo_trajectory")
  if (isTRUE(plan$wide) && plan$dashboard != "focus" && nrow(mat) > 1L && plan$metrics[1L] %in% visuals) {
    left <- if (nrow(mat) > 2L && plan$metrics[2L] %in% visuals) 2L else 1L
    right <- left + seq_len(nrow(mat) - left)
    mat <- cbind(rep(seq_len(left), each = length(right)), mat[rep(right, each = left), , drop = FALSE])
    widths <- c(0.44, rep(0.56 / 6, 6))
    heights <- rep(heights[right] / left, each = left)
  }
  list(mat = mat, widths = widths, heights = heights, groups = groups)
}


#' Arrange modules into rows; dial trios share a row and focus support modules become tiles.
#' @keywords internal
#' @noRd
.presentationGroups <- function(metrics, dashboard) {
  if (dashboard == "focus") {
    rest <- if (length(metrics) > 1L) split(metrics[-1L], ceiling(seq_along(metrics[-1L]) / 3)) else list()
    return(list(metrics = c(list(metrics[1L]), unname(rest)),
                tiles = c(FALSE, rep(TRUE, length(rest)))))
  }
  groups <- list(); i <- 1L
  while (i <= length(metrics)) {
    if (metrics[i] %in% c("heading", "pitch", "roll")) {
      j <- i
      while (j < length(metrics) && metrics[j + 1L] %in% c("heading", "pitch", "roll")) j <- j + 1L
      groups[[length(groups) + 1L]] <- metrics[i:j]
      i <- j + 1L
    } else {
      groups[[length(groups) + 1L]] <- metrics[i]
      i <- i + 1L
    }
  }
  list(metrics = groups, tiles = rep(FALSE, length(groups)))
}


#' Relative row height for a full module.
#' @keywords internal
#' @noRd
.moduleHeight <- function(metric) {
  type <- .overlayMetricRegistry()[[metric]]$type
  switch(type, trajectory = 3.1, orientation = 2.1, dial = 2.1, 1.15)
}


#' Draw one registered module.
#' @keywords internal
#' @noRd
.drawMetricModule <- function(metric, fd, clip, current_time, theme, plan, context, model, motion) {
  spec <- .overlayMetricRegistry()[[metric]]
  if (isTRUE(theme$standalone) && spec$type == "orientation")
    graphics::par(mar = c(0.6, 0.6, 1.3, 0.6)) else
    if (isTRUE(theme$standalone) && spec$type == "dial")
    graphics::par(mar = c(0.6, 0.6, 0.6, 0.6)) else
    if (spec$type %in% c("orientation", "dial")) graphics::par(mar = c(0.5, 3.1, 1.3, 0.8)) else
    if (spec$type == "trajectory") graphics::par(mar = c(0.5, 0.5, 1.3, 0.5)) else
    graphics::par(mar = c(1.2, 3.1, 2.7, 0.8))
  if (spec$type == "orientation")
    return(.drawPreparedAttitudeModel(fd, theme, model, motion, label = spec$label,
                                      world.camera = plan$world.camera))
  if (spec$type == "dial") return(.drawDial(metric, .scalarValue(fd, metric), theme))
  if (spec$type == "trajectory")
    return(.drawPseudoTrajectory(context$trajectory, current_time, plan$windows[[metric]],
                                 .scalarValue(fd, "heading"), theme, label = spec$label))
  if (spec$type == "vedba")
    return(.drawVedbaPanel(clip, current_time, plan$windows[[metric]], .scalarValue(fd, metric),
                           theme, context$ranges[[metric]], context$max.gap))
  if (spec$type == "vertical_velocity")
    return(.drawVerticalVelocityPanel(clip, current_time, plan$windows[[metric]], .scalarValue(fd, metric),
                                      theme, context$ranges[[metric]], context$max.gap))
  .drawSeriesPanel(clip, current_time, plan$windows[[metric]], metric, spec$label, spec$unit,
                   .scalarValue(fd, metric), theme, invert = spec$type == "depth", fill = spec$colour,
                   fixed.range = context$ranges[[metric]], max.gap = context$max.gap)
}


#' Draw a compact current-value tile for a focus-dashboard support metric.
#' @keywords internal
#' @noRd
.drawMetricTile <- function(metric, fd, theme) {
  spec <- .overlayMetricRegistry()[[metric]]
  graphics::par(mar = c(0.4, 0.4, 0.4, 0.4))
  plot(0, 0, type = "n", ann = FALSE, axes = FALSE, xlim = c(0, 1), ylim = c(0, 1))
  .drawPanelBackground(theme)
  if (metric == "orientation") {
    value <- sprintf("H %s\u00b0  P %s\u00b0  R %s\u00b0", .formatOverlayValue(.scalarValue(fd, "heading"), 0),
                     .formatOverlayValue(.scalarValue(fd, "pitch"), 0),
                     .formatOverlayValue(.scalarValue(fd, "roll"), 0))
  } else if (metric == "pseudo_trajectory") {
    value <- "Local Track"
  } else {
    value <- paste(.formatOverlayValue(.scalarValue(fd, metric), 2), spec$unit)
  }
  graphics::text(0.06, 0.70, spec$label, adj = 0, col = theme$muted, cex = 0.75, font = 2)
  graphics::text(0.06, 0.35, value, adj = 0, col = theme$value, cex = 1.05, font = 1)
  invisible()
}


#' A prominent, auto-sized guidance header (the "what to look for" instruction) spanning the panel top.
#' @keywords internal
#' @noRd
.drawHeader <- function(caption, theme) {
  plot(0, 0, type = "n", ann = FALSE, axes = FALSE, xlim = c(0, 1), ylim = c(0, 1))
  .drawPanelBackground(theme)
  if (is.null(caption) || !nzchar(caption)) return(invisible())
  w <- graphics::strwidth(caption, units = "inches", cex = 1)
  cex <- if (w > 0) min(1.3, 0.97 * graphics::par("pin")[1] / w) else 1.1
  graphics::text(0.5, 0.5, caption, col = theme$text, font = 2, cex = cex, xpd = NA)
}



################################################################################
# Panel drawers (internal) #####################################################
################################################################################

#' Circular orientation gauge for heading / pitch / roll.
#' @keywords internal
#' @noRd
.drawDial <- function(metric, value, theme) {
  # Include the cardinal points and readout inside the standalone panel.
  xlim <- if (isTRUE(theme$standalone)) c(-1.55, 1.55) else c(-1.15, 1.15)
  ylim <- if (isTRUE(theme$standalone)) c(-1.52, 1.94) else xlim
  plot(0, 0, type = "n", xlim = xlim, ylim = ylim, axes = FALSE, ann = FALSE, asp = 1)
  .drawPanelBackground(theme)
  graphics::symbols(0, 0, circles = 1, inches = FALSE, add = TRUE,
                    bg = grDevices::adjustcolor("black", 0.62), fg = theme$muted)
  if (identical(metric, "heading")) {
    ang <- c(0, pi/2, pi, -pi/2) - pi/2
    graphics::text(-1.34 * cos(ang), -1.34 * sin(ang), c("N","W","S","E"), cex = 0.72, col = theme$text)
    for (a in ang) graphics::lines(c(0, -1.05 * cos(a)), c(0, 1.05 * sin(a)), col = "grey45", lwd = 0.5)
    if (is.finite(value)) {
      rad <- (90 - value) * pi/180
      graphics::arrows(cos(rad) * -0.62, sin(rad) * -0.62, cos(rad) * 0.62, sin(rad) * 0.62, col = "#ff3b30", lwd = 2.4, length = 0.13)
    }
  } else {
    grid_a <- if (identical(metric, "pitch")) seq(-90, 90, 30) else seq(-150, 180, 30)
    for (a in grid_a * pi/180) graphics::lines(c(0, -1.05 * cos(a)), c(0, 1.05 * sin(a)), col = "grey45", lwd = 0.5)
    for (a in grid_a) graphics::text(-1.30 * cos(a * pi/180), 1.30 * sin(a * pi/180), a, cex = 0.58, col = theme$text)
    if (is.finite(value)) {
      rad <- value * pi/180
      graphics::segments(0.62 * cos(rad), -0.62 * sin(rad), -0.62 * cos(rad), 0.62 * sin(rad), col = "#34c8c8", lwd = 2.6)
      graphics::points(0, 0, pch = 16, col = "#34c8c8", cex = 1.2)
    }
  }
  readout <- if (is.finite(value)) sprintf("%.0f\u00b0", value) else "NA"
  if (isTRUE(theme$standalone)) {
    graphics::text(0, 1.76, paste(tools::toTitleCase(metric), readout), font = 2, col = theme$text)
  } else {
    graphics::text(0, 1.74, tools::toTitleCase(metric), cex = 1.1, font = 2, xpd = NA, col = theme$text)
    graphics::text(0, 1.46, readout, cex = 0.95, xpd = NA, col = theme$value)
  }
}


#' Draw a shared title and optional live value at the top of a dashboard figure.
#' @keywords internal
#' @noRd
.drawMetricTitle <- function(label, theme, value = NULL) {
  cex <- 1.18
  size <- graphics::par("fin")
  available <- size[1L] * 0.94
  width_at_target <- graphics::strwidth(label, units = "inches", cex = cex, family = "sans", font = 2)
  line <- graphics::strheight("Hg", units = "inches", cex = cex, family = "sans", font = 2) / size[2L]
  if (is.finite(width_at_target) && width_at_target > available)
    cex <- cex * available / width_at_target
  x <- graphics::grconvertX(0.5, from = "nfc", to = "user")
  title.y <- graphics::grconvertY(1 - 0.82 * line, from = "nfc", to = "user")
  graphics::text(x, title.y, label, cex = cex, col = theme$text, family = "sans", font = 2, xpd = TRUE)
  if (!is.null(value)) {
    value.y <- graphics::grconvertY(1 - 1.99 * line, from = "nfc", to = "user")
    graphics::text(x, value.y, value, cex = 0.90, col = theme$value, family = "sans", font = 1, xpd = TRUE)
  }
  invisible()
}


# Draw strokes and filled areas within contiguous samples only.
.drawOverlayTrace <- function(datetime, values, max.gap, line = NULL, lwd = 1, fill = NULL, baseline = 0) {
  ok <- is.finite(values)
  groups <- split(which(ok), .overlaySegments(datetime, ok, max.gap)[ok])
  for (group in groups) {
    if (length(group) < 2L) next
    x <- datetime[group]
    y <- values[group]
    if (!is.null(fill))
      graphics::polygon(c(x, rev(x)), c(y, rep(baseline, length(y))), col = fill, border = NA)
    if (!is.null(line)) graphics::lines(x, y, col = line, lwd = lwd)
  }
}

#' Scrolling time-series panel with a clip-stable scale and the current value marked.
#' @keywords internal
#' @noRd
.drawSeriesPanel <- function(clip, current_time, win, col, label, unit, cur_val, theme, invert, fill,
                             fixed.range = NULL, max.gap) {
  wd <- clip[abs(as.numeric(difftime(clip$datetime, current_time, units = "secs"))) <= win / 2, ]
  y <- wd[[col]]
  rng <- if (is.null(fixed.range)) .overlayRange(y, if (col == "depth") "depth" else "series") else fixed.range
  ylim <- if (invert) c(rng[2], rng[1]) else rng
  xlim <- current_time + c(-1, 1) * win / 2
  plot(wd$datetime, y, type = "n", xlab = "", ylab = "", xaxs = "i", yaxs = "i",
       axes = FALSE, ylim = ylim, xlim = xlim)
  .drawPanelBackground(theme)
  usr <- graphics::par("usr"); base <- if (invert) usr[4] else usr[3]
  .drawOverlayTrace(wd$datetime, y, max.gap, line = fill, lwd = 1.25,
                    fill = grDevices::adjustcolor(fill, 0.35), baseline = base)
  graphics::abline(v = current_time, col = grDevices::adjustcolor(theme$text, 0.35), lwd = 0.7)
  if (is.finite(cur_val)) graphics::points(current_time, cur_val, col = "#ff3b30", pch = 16, cex = 1.5)
  current_label <- if (is.finite(cur_val)) sprintf("%s %s", .formatOverlayValue(cur_val, 2), unit) else "NA"
  .drawMetricTitle(label, theme, current_label)
  graphics::axis(2, at = pretty(rng), las = 1, cex.axis = 0.65, col = "grey60", col.axis = theme$text)
  invisible()
}


#' VeDBA activity envelope: raw trace plus a one-second display-only smoother.
#' @keywords internal
#' @noRd
.drawVedbaPanel <- function(clip, current_time, win, cur_val, theme, fixed.range, max.gap) {
  wd <- clip[abs(as.numeric(difftime(clip$datetime, current_time, units = "secs"))) <= win / 2, ]
  smooth <- if (".overlay_vedba" %in% names(wd)) wd$.overlay_vedba else wd$vedba
  xlim <- current_time + c(-1, 1) * win / 2
  plot(wd$datetime, smooth, type = "n", xlab = "", ylab = "", xaxs = "i", yaxs = "i",
       axes = FALSE, ylim = fixed.range, xlim = xlim)
  .drawPanelBackground(theme)
  .drawOverlayTrace(wd$datetime, smooth, max.gap, fill = grDevices::adjustcolor("#ffd60a", 0.24))
  .drawOverlayTrace(wd$datetime, wd$vedba, max.gap, line = grDevices::adjustcolor(theme$muted, 0.48), lwd = 0.65)
  .drawOverlayTrace(wd$datetime, smooth, max.gap, line = "#ffd60a", lwd = 1.8)
  graphics::abline(v = current_time, col = grDevices::adjustcolor(theme$text, 0.35), lwd = 0.7)
  if (is.finite(cur_val)) graphics::points(current_time, cur_val, col = "#ffffff", bg = "#ffd60a",
                                           pch = 21, cex = 1.3, lwd = 1.2)
  current_label <- if (is.finite(cur_val)) sprintf("%s g", .formatOverlayValue(cur_val, 3)) else "NA"
  .drawMetricTitle("VeDBA Activity", theme, current_label)
  graphics::axis(2, at = pretty(fixed.range), las = 1, cex.axis = 0.65,
                 col = theme$muted, col.axis = theme$text)
  invisible()
}


#' Signed vertical velocity: ascent above, descent below, with a stable symmetric scale and zero line.
#' @keywords internal
#' @noRd
.drawVerticalVelocityPanel <- function(clip, current_time, win, cur_val, theme, fixed.range, max.gap) {
  wd <- clip[abs(as.numeric(difftime(clip$datetime, current_time, units = "secs"))) <= win / 2, ]
  displayed <- -wd$vertical_velocity
  ylim <- c(-fixed.range[2], -fixed.range[1])
  xlim <- current_time + c(-1, 1) * win / 2
  plot(wd$datetime, displayed, type = "n", xlab = "", ylab = "", xaxs = "i", yaxs = "i",
       axes = FALSE, ylim = ylim, xlim = xlim)
  .drawPanelBackground(theme)
  ascent <- pmax(displayed, 0)
  descent <- pmin(displayed, 0)
  .drawOverlayTrace(wd$datetime, ascent, max.gap, fill = grDevices::adjustcolor("#64d2ff", 0.38))
  .drawOverlayTrace(wd$datetime, descent, max.gap, fill = grDevices::adjustcolor("#ff9f0a", 0.42))
  ascent_line <- displayed; ascent_line[ascent_line < 0] <- NA_real_
  descent_line <- displayed; descent_line[descent_line > 0] <- NA_real_
  .drawOverlayTrace(wd$datetime, ascent_line, max.gap, line = "#64d2ff", lwd = 1.5)
  .drawOverlayTrace(wd$datetime, descent_line, max.gap, line = "#ff9f0a", lwd = 1.5)
  graphics::abline(h = 0, col = theme$text, lwd = 1.0)
  graphics::abline(v = current_time, col = grDevices::adjustcolor(theme$text, 0.35), lwd = 0.7)
  if (is.finite(cur_val)) graphics::points(current_time, -cur_val, col = "#ffffff",
                                           bg = if (cur_val >= 0) "#ff9f0a" else "#64d2ff",
                                           pch = 21, cex = 1.3, lwd = 1.2)
  direction <- if (!is.finite(cur_val) || abs(cur_val) < 1e-9) "" else if (cur_val > 0) " \u00b7 Descent" else " \u00b7 Ascent"
  current_label <- if (is.finite(cur_val))
    sprintf("%s m/s%s", .formatOverlayValue(cur_val, 2, signed = TRUE), direction) else "NA"
  .drawMetricTitle("Vertical Velocity", theme, current_label)
  ticks <- pretty(ylim)
  graphics::axis(2, at = ticks, labels = .formatOverlayValue(-ticks, 1, signed = TRUE), las = 1,
                 cex.axis = 0.62, col = theme$muted, col.axis = theme$text)
  graphics::text(graphics::par("usr")[1], ylim[2] * 0.82, "Ascent", adj = 0,
                 col = "#64d2ff", font = 2, cex = 0.62)
  graphics::text(graphics::par("usr")[1], ylim[1] * 0.82, "Descent", adj = 0,
                 col = "#ff9f0a", font = 2, cex = 0.62)
  invisible()
}


#' Project the whole pseudo-track once into a fixed local 3-D display coordinate system.
#' @keywords internal
#' @noRd
.preparePseudoTrajectory <- function(clip, max.gap = .overlayGapLimit(clip)) {
  ok <- is.finite(clip$pseudo_lon) & is.finite(clip$pseudo_lat) & is.finite(clip$pseudo_depth)
  if (sum(ok) < 2L) return(list(available = FALSE))
  lon0 <- stats::median(clip$pseudo_lon[ok]); lat0 <- stats::median(clip$pseudo_lat[ok])
  xy <- .projLocal(clip$pseudo_lon, clip$pseudo_lat, lon0, lat0, 6371000)
  east <- xy$e; north <- xy$n; depth <- clip$pseudo_depth
  horizontal_span <- max(diff(range(east[ok])), diff(range(north[ok])), 1)
  depth_span <- diff(range(depth[ok]))
  vertical_exaggeration <- if (is.finite(depth_span) && depth_span > 0)
    min(8, max(1, 0.38 * horizontal_span / depth_span)) else 1

  # Fixed oblique camera: east runs mostly right, north recedes up-right, depth points down.
  screen_x <- 0.866 * east - 0.5 * north
  surface_y <- 0.25 * east + 0.433 * north
  screen_y <- surface_y - vertical_exaggeration * depth
  ok_screen <- ok & is.finite(screen_x) & is.finite(screen_y)
  segment <- .overlaySegments(clip$datetime, ok_screen, max.gap)
  xlim <- .paddedRange(c(screen_x[ok_screen], 0), 0.10)
  ylim <- .paddedRange(c(screen_y[ok_screen], surface_y[ok_screen], 0), 0.10)
  scale_m <- .niceScale(horizontal_span / 4)
  list(available = TRUE, datetime = clip$datetime, east = east, north = north, depth = depth,
       x = screen_x, y = screen_y, surface_y = surface_y, ok = ok_screen, xlim = xlim, ylim = ylim,
       segment = segment, vertical_exaggeration = vertical_exaggeration, scale_m = scale_m)
}


#' Draw a stable pseudo-trajectory with past/future context, current point and a surface tie-line.
#' @keywords internal
#' @noRd
.drawPseudoTrajectory <- function(track, current_time, win, heading, theme,
                                  label = .overlayMetricRegistry()$pseudo_trajectory$label) {
  if (is.null(track) || !isTRUE(track$available)) {
    plot(0, 0, type = "n", axes = FALSE, ann = FALSE, xlim = c(0, 1), ylim = c(0, 1))
    .drawPanelBackground(theme)
    .drawMetricTitle(label, theme)
    graphics::text(0.5, 0.5, "Trajectory unavailable", col = theme$muted, cex = 0.9)
    return(invisible())
  }
  if (!is.null(track$camera))
    return(.drawObliqueTrajectory(track, current_time, win, theme, label))
  plot(0, 0, type = "n", axes = FALSE, ann = FALSE, xlim = track$xlim, ylim = track$ylim,
       xaxs = "i", yaxs = "i", asp = 1)
  .drawPanelBackground(theme)
  delta <- as.numeric(difftime(track$datetime, current_time, units = "secs"))
  past <- which(track$ok & delta >= -win / 2 & delta <= 0)
  future <- which(track$ok & delta > 0 & delta <= win / 2)
  visible <- c(past, future)
  .drawSegmentedTrack(track$x, track$surface_y, visible, track$segment,
                      col = grDevices::adjustcolor("#64d2ff", 0.28), lwd = 0.8, lty = 2)
  .drawSegmentedTrack(track$x, track$y, future, track$segment, col = theme$muted, lwd = 1.2, lty = 3)
  .drawSegmentedTrack(track$x, track$y, past, track$segment, col = "#30d158", lwd = 2.6, lty = 1)
  now <- .overlayTrackPosition(as.numeric(track$datetime), track$ok, track$segment, as.numeric(current_time))
  if (!is.null(now)) {
    position <- drop((1 - now$fraction) * c(track$x[now$left], track$y[now$left], track$surface_y[now$left]) +
      now$fraction * c(track$x[now$right], track$y[now$right], track$surface_y[now$right]))
    graphics::segments(position[1], position[3], position[1], position[2],
                       col = grDevices::adjustcolor("#64d2ff", 0.55), lty = 2, lwd = 1)
    graphics::points(position[1], position[3], pch = 1, cex = 0.7, col = "#64d2ff")
    graphics::points(position[1], position[2], pch = 21, cex = 1.45,
                     col = "white", bg = "#ff453a", lwd = 1.2)
    if (is.finite(heading)) {
      arrow_m <- max(track$scale_m * 0.6, 1)
      de <- sin(heading * pi / 180) * arrow_m
      dn <- cos(heading * pi / 180) * arrow_m
      graphics::arrows(position[1], position[2], position[1] + 0.866 * de - 0.5 * dn,
                       position[2] + 0.25 * de + 0.433 * dn, col = "#ffd60a", lwd = 1.8, length = 0.09)
    }
  }
  usr <- graphics::par("usr")
  sx <- usr[1] + diff(usr[1:2]) * 0.07; sy <- usr[3] + diff(usr[3:4]) * 0.09
  dx <- 0.866 * track$scale_m; dy <- 0.25 * track$scale_m
  graphics::segments(sx, sy, sx + dx, sy + dy, col = theme$text, lwd = 2)
  graphics::text(sx + dx / 2, sy + dy + diff(usr[3:4]) * 0.035,
                 sprintf("%s m", format(track$scale_m, trim = TRUE, scientific = FALSE)),
                 col = theme$text, cex = 0.62)
  graphics::text(usr[2] - diff(usr[1:2]) * 0.03, usr[4] - diff(usr[3:4]) * 0.06,
                 sprintf("Depth \u00d7%.1f", track$vertical_exaggeration), adj = 1,
                 col = theme$muted, cex = 0.65)
  graphics::legend("bottomright", legend = c("Past", "Future", "Surface"),
                   col = c("#30d158", theme$muted, grDevices::adjustcolor("#64d2ff", 0.55)),
                   lty = c(1, 3, 2), lwd = c(2.2, 1.2, 0.8), bty = "n",
                   text.col = theme$text, cex = 0.54, horiz = TRUE, inset = 0.015)
  .drawMetricTitle(label, theme)
  invisible()
}


#' Draw only within contiguous valid pseudo-track segments, never across a sensor gap.
#' @keywords internal
#' @noRd
.drawSegmentedTrack <- function(x, y, index, segment, col, lwd, lty) {
  if (length(index) < 2L) return(invisible())
  groups <- split(index, segment[index])
  for (group in groups)
    if (length(group) > 1L) graphics::lines(x[group], y[group], col = col, lwd = lwd, lty = lty)
  invisible()
}


# Interpolate only inside a contiguous segment, including exact observations at either end.
.overlayTrackPosition <- function(time, valid, segment, now) {
  left <- findInterval(now, time)
  if (left == 0L || !valid[left]) return(NULL)
  if (time[left] == now) return(list(left = left, right = left, fraction = 0))
  right <- left + 1L
  if (right > length(time) || segment[left] != segment[right]) return(NULL)
  list(left = left, right = right, fraction = (now - time[left]) / (time[right] - time[left]))
}

# Prepare clip edges, reference geometry and stable color data in world coordinates.
.prepareObliqueTrajectory <- function(clip, view, limits = NULL, max.gap = .overlayGapLimit(clip)) {
  color.by <- view$color.by
  if (!is.null(color.by) && (!is.numeric(clip[[color.by]]) || !is.null(dim(clip[[color.by]]))))
    .abort("{.arg color.by} must name a numeric column in {.arg data}: {.val {color.by}}.")
  ok <- is.finite(clip$pseudo_lon) & is.finite(clip$pseudo_lat) & is.finite(clip$pseudo_depth)
  if (sum(ok) < 2L) return(list(available = FALSE))
  time <- as.numeric(clip$datetime)
  if (is.null(limits)) limits <- range(time)
  limits <- as.numeric(limits)
  at <- sort(unique(c(limits, time[time > limits[1] & time < limits[2]])))
  in.view <- ok & time >= limits[1] & time <= limits[2]
  origin <- if (any(in.view)) in.view else ok
  xy <- .projLocal(clip$pseudo_lon, clip$pseudo_lat, stats::median(clip$pseudo_lon[origin]),
                   stats::median(clip$pseudo_lat[origin]), 6371000)
  interpolate <- function(x) .interpolateOverlayColumn(time, replace(x, !ok, NA_real_), at, max.gap)
  east <- interpolate(xy$e)
  north <- interpolate(xy$n)
  depth <- interpolate(clip$pseudo_depth)
  ok <- is.finite(east) & is.finite(north) & is.finite(depth)
  if (sum(ok) < 2L) return(list(available = FALSE))
  segment <- .overlaySegments(at, ok, max.gap)
  edges <- which(diff(segment) == 0L)

  camera <- .overlayWorldCamera(view$camera$azimuth, view$camera$elevation)
  depth.origin <- stats::median(depth[ok])
  xyz <- function(north, east, down) cbind(north, east, down - depth.origin)
  world <- list(path = xyz(north, east, depth))
  depth.ticks <- pretty(range(depth[ok]), n = 4)
  north.lim <- .paddedRange(north[ok], 0.06)
  east.lim <- .paddedRange(east[ok], 0.06)
  scale_m <- .niceScale(max(diff(north.lim), diff(east.lim)) / 4)
  corners <- expand.grid(north = north.lim, east = east.lim)[c(1, 2, 4, 3, 1), ]

  floor.depth <- view$reference.depth
  if (!is.null(floor.depth)) {
    depth.range <- range(depth[ok])
    if (identical(floor.depth, "auto"))
      floor.depth <- max(max(depth.ticks), depth.range[2L] + 0.05 * max(diff(depth.range), 1))
    if (floor.depth < depth.range[2L])
      .abort("{.arg reference.depth} must be at least as deep as the deepest trajectory point in the clip.")
    depth.ticks <- sort(unique(c(depth.ticks[depth.ticks < floor.depth], floor.depth)))
    grid <- function(lim) {
      steps <- floor(diff(lim) / (2 * scale_m))
      mean(lim) + seq.int(-steps, steps) * scale_m
    }
    north.grid <- grid(north.lim)
    east.grid <- grid(east.lim)
    world$floor <- xyz(corners$north, corners$east, floor.depth)
    world$grid.start <- rbind(xyz(north.grid, east.lim[1L], floor.depth),
                              xyz(north.lim[1L], east.grid, floor.depth))
    world$grid.end <- rbind(xyz(north.grid, east.lim[2L], floor.depth),
                            xyz(north.lim[2L], east.grid, floor.depth))
    world$footprint <- xyz(north, east, floor.depth)
    if (view$show.cardinal.labels)
      world$cardinals <- .referencePlaneCardinals(north.lim, east.lim, floor.depth - depth.origin)
  }
  if (!view$follow.heading) {
    left.corner <- which.min(xyz(corners$north, corners$east, depth.origin) %*% camera$right)
    world$depth.axis <- xyz(corners$north[left.corner], corners$east[left.corner], depth.ticks)
  }
  colors <- rep("#30d158", length(edges))
  color.scale <- NULL
  if (!is.null(color.by)) {
    values <- interpolate(clip[[color.by]])
    edge.values <- values[edges] / 2 + values[edges + 1L] / 2
    mapped <- is.finite(edge.values)
    if (!any(mapped)) {
      cli::cli_warn("No usable values in {.val {color.by}} along the rendered trail. Using one trail color.")
    } else {
      palette <- grDevices::colorRampPalette(c("#D1FCFF", "#61C9F5", "#508EFF"), space = "Lab")(96L)
      range <- range(values[ok & is.finite(values)])
      colors[!mapped] <- "#aab4bd"
      index <- if (range[1L] == range[2L]) length(palette) %/% 2L else {
        norm <- max(abs(range))
        1L + round((length(palette) - 1L) * .rescale(edge.values[mapped] / norm, from = range / norm))
      }
      colors[mapped] <- palette[index]
      if (view$show.legend && range[1L] != range[2L])
        color.scale <- list(palette = palette, range = range,
                            label = .defaultColorLabel(if (color.by == "pseudo_depth") "depth" else color.by))
    }
  }

  track <- list(available = TRUE, datetime = at, ok = ok, segment = segment, edges = edges,
                colors = colors, color.scale = color.scale, reference.depth = floor.depth,
                reference.marker = view$reference.marker, depth.ticks = depth.ticks, scale_m = scale_m)
  track <- .projectObliqueTrajectory(track, camera, world)
  extent <- rbind(track$path, track$floor, track$depth.axis, track$cardinals)
  if (view$follow.heading) {
    # Bound every azimuth using each point's horizontal distance from the pivot.
    framing <- rbind(world$path[ok, , drop = FALSE], world$floor, world$cardinals)
    radius <- sqrt(rowSums(framing[, 1:2, drop = FALSE]^2))
    radius.max <- max(radius, na.rm = TRUE)
    screen.y <- framing[, 3L] * camera$up[3L]
    span.y <- radius * sqrt(sum(camera$up[1:2]^2))
    track$depth.axis <- cbind(-radius.max, (depth.ticks - depth.origin) * camera$up[3L])
    extent <- rbind(cbind(c(-radius.max, radius.max), range(screen.y - span.y, screen.y + span.y, na.rm = TRUE)),
                    track$depth.axis)
    track$world <- world
  }
  track$xlim <- .paddedRange(extent[, 1L], 0.14)
  track$ylim <- .paddedRange(extent[, 2L], 0.14)
  track
}


# Lay out sans-serif glyph outlines in east/north coordinates so the same
# projection foreshortens them and the grid. The tops of all letters point north.
.referencePlaneCardinals <- function(north.lim, east.lim, down) {
  if (!requireNamespace("systemfonts", quietly = TRUE) || utils::packageVersion("systemfonts") < "1.2.0")
    .abort("{.arg show.cardinal.labels} requires the {.pkg systemfonts} package (1.2.0 or later).")

  labels <- c("N", "S", "E", "W")
  font <- systemfonts::match_fonts("sans")
  glyphs <- systemfonts::glyph_info(labels, path = font$path, index = font$index)
  outlines <- systemfonts::glyph_outline(glyphs$index, font$path, font$index, size = 96)
  if (!all(seq_along(labels) %in% outlines$glyph))
    .abort("The system sans-serif font is missing outlines for the trajectory's cardinal labels.")

  span <- max(diff(north.lim), diff(east.lim))
  scale <- 0.055 * span / diff(range(outlines$y))
  gap <- 0.028 * span
  letter.paths <- lapply(seq_along(labels), function(i) {
    outline <- outlines[outlines$glyph == i, ]
    x <- scale * (outline$x - mean(range(outline$x)))
    y <- scale * (outline$y - mean(range(outline$y)))
    north <- c(north.lim[2L] + gap + max(y), north.lim[1L] - gap + min(y), rep(mean(north.lim), 2L))
    east <- c(rep(mean(east.lim), 2L), east.lim[2L] + gap + max(x), east.lim[1L] - gap + min(x))
    contours <- split(seq_along(x), outline$contour)
    path <- do.call(rbind, lapply(contours, function(rows) {
      rbind(cbind(north[i] + y[rows], east[i] + x[rows], down), NA_real_)
    }))
    path <- path[-nrow(path), , drop = FALSE]
    rownames(path) <- rep(labels[i], nrow(path))
    path
  })
  do.call(rbind, letter.paths)
}


# Reproject the path and its reference plane together as the camera turns.
.projectObliqueTrajectory <- function(track, camera, world = track$world) {
  basis <- cbind(camera$right, camera$up)
  track$camera <- camera
  for (part in names(world)) track[[part]] <- world[[part]] %*% basis
  track
}

# Clip contiguous projected edges to the time window before drawing them.
.drawObliqueTrail <- function(track, from, to, colors, width) {
  time <- track$datetime
  edges <- track$edges
  visible <- time[edges] < to & time[edges + 1L] > from & from < to
  left <- edges[visible]
  right <- left + 1L
  if (!length(left)) return(invisible())
  span <- time[right] - time[left]
  start <- pmax(0, (from - time[left]) / span)
  end <- pmin(1, (to - time[left]) / span)
  path <- track$path
  origin <- path[left, , drop = FALSE]
  delta <- path[right, , drop = FALSE] - origin
  a <- origin + start * delta
  b <- origin + end * delta
  graphics::segments(a[, 1L], a[, 2L], b[, 1L], b[, 2L], col = rep_len(colors, length(edges))[visible], lwd = width)
}

.drawObliqueTrajectory <- function(track, current_time, win, theme, label) {
  plot(0, 0, type = "n", axes = FALSE, ann = FALSE, xlim = track$xlim, ylim = track$ylim,
       xaxs = "i", yaxs = "i", asp = 1)
  .drawPanelBackground(theme)
  guide <- grDevices::adjustcolor(theme$muted, 0.42)
  usr <- graphics::par("usr")
  if (!is.null(track$floor)) {
    graphics::lines(track$floor, col = guide)
    a <- track$grid.start
    b <- track$grid.end
    graphics::segments(a[, 1L], a[, 2L], b[, 1L], b[, 2L], col = grDevices::adjustcolor(theme$muted, 0.32))
    if (is.null(track$cardinals)) {
      graphics::text(mean(range(track$floor[, 1L])),
                     min(track$floor[, 2L]) - 0.025 * diff(usr[3:4]),
                     "Reference Plane", col = theme$muted, cex = 0.65)
    } else {
      paths <- track$cardinals
      for (direction in c("N", "S", "E", "W")) {
        glyph <- paths[rownames(paths) == direction, , drop = FALSE]
        graphics::polypath(glyph[, 1L], glyph[, 2L], border = NA, rule = "evenodd",
                           col = if (direction == "N") "#BE7A7E" else theme$muted)
      }
    }
  }
  if (abs(track$camera$up[3]) > 0.1) {
    axis <- track$depth.axis
    tick <- 0.014 * diff(usr[1:2])
    graphics::lines(axis, col = guide)
    graphics::segments(axis[, 1L] - tick, axis[, 2L], axis[, 1L], axis[, 2L], col = guide)
    graphics::text(axis[, 1L] - 1.4 * tick, axis[, 2L], track$depth.ticks, adj = 1, col = theme$muted, cex = 0.65)
    graphics::text(axis[1L, 1L] - tick, axis[1L, 2L] + 0.035 * diff(usr[3:4]), "Depth (m)",
                   adj = 1, col = theme$muted, cex = 0.66)
  }

  now <- as.numeric(current_time)
  .drawObliqueTrail(track, now, now + win / 2, grDevices::adjustcolor(theme$text, 0.32), 2.3)
  .drawObliqueTrail(track, now - win / 2, now, track$colors, 3.8)
  position <- .overlayTrackPosition(track$datetime, track$ok, track$segment, now)
  if (!is.null(position)) {
    interpolate <- function(x) (1 - position$fraction) * x[position$left, ] + position$fraction * x[position$right, ]
    current <- interpolate(track$path)
    if (!is.null(track$footprint) && track$reference.marker != "none") {
      footprint <- interpolate(track$footprint)
      if (track$reference.marker == "drop-line") {
        graphics::segments(current[1L], current[2L], footprint[1L], footprint[2L],
                           col = grDevices::adjustcolor(theme$muted, 0.85), lwd = 1.65)
        graphics::points(footprint[1L], footprint[2L], pch = 1, col = theme$muted, cex = 0.8)
      } else {
        angle <- seq(0, 2 * pi, length.out = 33)
        radius <- 0.12 * track$scale_m
        foreshortening <- sqrt(sum(track$camera$up[1:2]^2))
        graphics::polygon(footprint[1L] + radius * cos(angle),
                          footprint[2L] + radius * foreshortening * sin(angle),
                          col = grDevices::adjustcolor(theme$text, 0.34), border = NA)
      }
    }
    graphics::points(current[1], current[2], pch = 21, cex = 1.35,
                     col = "#ffffff", bg = "#ff453a", lwd = 1.4)
  }

  sx <- usr[1L] + 0.07 * diff(usr[1:2])
  sy <- usr[3L] + 0.06 * diff(usr[3:4])
  graphics::segments(sx, sy, sx + track$scale_m, sy, col = theme$text, lwd = 2)
  graphics::text(sx + track$scale_m / 2, sy + 0.028 * diff(usr[3:4]),
                 paste(track$scale_m, "m"), col = theme$text, cex = 0.68)
  if (!is.null(track$color.scale)) .drawTrajectoryColorLegend(track$color.scale, usr, theme)
  .drawMetricTitle(label, theme)
  invisible()
}

.drawTrajectoryColorLegend <- function(scale, usr, theme) {
  bar <- usr[1L] + c(0.61, 0.93) * diff(usr[1:2])
  y <- usr[3L] + c(0.033, 0.061, 0.087, 0.120) * diff(usr[3:4])
  edges <- seq(bar[1L], bar[2L], length.out = length(scale$palette) + 1L)
  graphics::rect(head(edges, -1L), y[2L], tail(edges, -1L), y[3L], col = scale$palette, border = NA)
  graphics::text(mean(bar), y[4L], scale$label, col = theme$text, cex = 0.75)
  graphics::text(bar, y[1L], format(signif(scale$range, 4L), trim = TRUE), col = theme$text, cex = 0.71)
}


#' Scrolling three-axis trace (e.g. body gyroscope or acceleration) with a now-marker and legend.
#' Axes whose column is absent are skipped; the panel degrades to a placeholder if none are present.
#' @keywords internal
#' @noRd
.drawTriTrace <- function(clip, current_time, win, cols, labels, title, theme, fd, max.gap) {
  present <- cols %in% names(clip)
  line.cols <- c("#ff453a", "#34c8c8", "#ffd60a")
  wd <- clip[abs(as.numeric(difftime(clip$datetime, current_time, units = "secs"))) <= win / 2, ]
  if (!any(present) || !nrow(wd)) {
    plot(0, 0, type = "n", axes = FALSE, ann = FALSE, xlim = c(0, 1), ylim = c(0, 1))
    .drawPanelBackground(theme)
    .drawMetricTitle(title, theme)
    graphics::text(0.5, 0.5, "unavailable", col = "grey55", cex = 0.95)
    return(invisible())
  }
  ys <- lapply(cols[present], function(c) wd[[c]])
  rng <- range(unlist(ys), na.rm = TRUE); if (!all(is.finite(rng))) rng <- c(-1, 1)
  plot(wd$datetime, ys[[1]], type = "n", xlab = "", ylab = "", xaxs = "i", axes = FALSE, ylim = rng,
       xlim = current_time + c(-1, 1) * win / 2)
  .drawPanelBackground(theme)
  graphics::abline(h = 0, col = "grey35", lwd = 0.6)
  cl <- line.cols[present]
  for (j in seq_along(ys)) .drawOverlayTrace(wd$datetime, ys[[j]], max.gap, line = cl[j], lwd = 1.1)
  for (j in seq_along(ys)) {
    cv <- fd[[cols[present][j]]]
    if (is.finite(cv)) graphics::points(current_time, cv, col = cl[j], pch = 16, cex = 1.1)
  }
  .drawMetricTitle(title, theme)
  graphics::axis(2, at = pretty(rng), las = 1, cex.axis = 0.62, col = "grey60", col.axis = theme$text)
  graphics::legend("topright", legend = labels[present], col = cl, lwd = 1.6, bty = "n",
                   text.col = theme$text, cex = 0.62, horiz = TRUE, xpd = NA, inset = c(0, -0.06))
}


#' Bottom strip: timestamp only (general dashboard).
#' @keywords internal
#' @noRd
.drawTimestamp <- function(datetime, theme, speed.label = NULL) {
  plot(0, 0, type = "n", ann = FALSE, axes = FALSE, xlim = c(0, 1), ylim = c(0, 1))
  .drawPanelBackground(theme)
  .drawOverlayClock(datetime, 0.52, theme, speed.label)
}


#' Consume a deliberately empty layout row without painting over the source video.
#' @keywords internal
#' @noRd
.drawTransparentSpacer <- function() {
  plot(0, 0, type = "n", ann = FALSE, axes = FALSE, xlim = c(0, 1), ylim = c(0, 1))
  invisible()
}


#' Bottom strip: timestamp plus an optional caption line (validation dashboards).
#' @keywords internal
#' @noRd
.drawCaption <- function(datetime, caption, theme, speed.label = NULL) {
  plot(0, 0, type = "n", ann = FALSE, axes = FALSE, xlim = c(0, 1), ylim = c(0, 1))
  .drawPanelBackground(theme)
  .drawOverlayClock(datetime, 0.72, theme, speed.label)
  if (!is.null(caption) && nzchar(caption))
    graphics::text(0.5, 0.26, caption, col = "grey70", cex = 0.72, xpd = NA)
}

# Center the clock and its optional speed badge together in the footer.
.drawOverlayClock <- function(datetime, y, theme, speed.label) {
  timestamp <- format(datetime, "%Y-%m-%d %H:%M:%OS1", tz = "UTC")
  clock.x <- 0.5
  if (!is.null(speed.label)) {
    clock.width <- graphics::strwidth(timestamp, family = "mono", font = 2)
    gap <- graphics::strwidth("0", family = "mono", font = 2)
    badge.cex <- 0.9
    badge.half.width <- graphics::strwidth(speed.label, cex = badge.cex, font = 2, family = "sans") / 2 + gap * 0.65
    badge.half.height <- min(0.22, graphics::strheight("0", cex = badge.cex, font = 2, family = "sans") * 0.9)
    badge.x <- 0.5 + (clock.width + gap) / 2
    clock.x <- 0.5 - gap / 2 - badge.half.width
    graphics::rect(badge.x - badge.half.width, y - badge.half.height,
                   badge.x + badge.half.width, y + badge.half.height, col = "#263b4b", border = NA)
    graphics::text(badge.x, y, speed.label, col = theme$text, cex = badge.cex, font = 2, family = "sans")
  }
  graphics::text(clock.x, y, timestamp, col = theme$text, cex = 1.0, font = 2, family = "mono")
}



################################################################################
# Small helpers (internal) #####################################################
################################################################################

#' Complete a caller-supplied theme, preserving compatibility with older internal tests.
#' @keywords internal
#' @noRd
.completeOverlayTheme <- function(theme) {
  if (is.null(theme$bg)) theme$bg <- "#080b0e"
  if (is.null(theme$canvas)) theme$canvas <- theme$bg
  if (is.null(theme$module)) theme$module <- grDevices::adjustcolor(theme$bg, 0.96)
  if (is.null(theme$border)) theme$border <- grDevices::adjustcolor("white", 0.25)
  if (is.null(theme$text)) theme$text <- "grey92"
  if (is.null(theme$muted)) theme$muted <- "grey65"
  if (is.null(theme$value)) theme$value <- "#ff453a"
  if (is.null(theme$overlay)) theme$overlay <- FALSE
  theme
}


#' Theme for a standalone canvas, opaque beside panel or transparent on-video modules.
#' @keywords internal
#' @noRd
.overlayTheme <- function(composition = "beside", background.alpha = 0.72) {
  if (composition == "overlay") {
    .completeOverlayTheme(list(canvas = "transparent", bg = "transparent",
                               module = grDevices::adjustcolor("#071017", background.alpha),
                               border = grDevices::adjustcolor("white", min(0.42, background.alpha)),
                               text = "#f5f7fa", muted = "#aab4bd", value = "#ffffff",
                               overlay = TRUE))
  } else {
    bg <- if (composition == "standalone") "#000000" else "#070b0f"
    .completeOverlayTheme(list(canvas = bg, bg = bg, module = "#101820", standalone = composition == "standalone",
                               border = "#293744", text = "#f5f7fa", muted = "#9aa6b2",
                               value = "#ffffff", overlay = FALSE))
  }
}


#' Paint the current panel's local backplate.
#' @keywords internal
#' @noRd
.drawPanelBackground <- function(theme) {
  usr <- graphics::par("usr")
  graphics::rect(usr[1], usr[3], usr[2], usr[4], col = theme$module,
                 border = theme$border, lwd = 0.7, xpd = FALSE)
  invisible()
}


#' A robust clip-stable y range for a dashboard metric.
#' @keywords internal
#' @noRd
.overlayRange <- function(x, metric = "series") {
  x <- x[is.finite(x)]
  if (!length(x)) return(if (metric == "vertical_velocity") c(-1, 1) else c(0, 1))
  if (metric == "vedba") return(c(0, max(0.05, unname(stats::quantile(x, 0.995, na.rm = TRUE)))))
  if (metric == "vertical_velocity") {
    lim <- max(0.05, unname(stats::quantile(abs(x), 0.995, na.rm = TRUE)))
    return(c(-lim, lim))
  }
  probs <- if (length(x) > 20L) c(0.005, 0.995) else c(0, 1)
  rng <- as.numeric(stats::quantile(x, probs, na.rm = TRUE, names = FALSE))
  if (metric != "depth" && rng[1] >= 0) rng[1] <- 0
  .paddedRange(rng, 0.06)
}


#' Pad a numeric range and safely expand constant inputs.
#' @keywords internal
#' @noRd
.paddedRange <- function(x, fraction = 0.08) {
  rng <- range(x[is.finite(x)], na.rm = TRUE)
  if (!all(is.finite(rng))) return(c(0, 1))
  span <- diff(rng)
  if (!is.finite(span) || span <= 0) span <- max(abs(rng), 1) * 0.1
  rng + c(-1, 1) * span * fraction
}


#' Select a readable metric scale length no larger than the requested target.
#' @keywords internal
#' @noRd
.niceScale <- function(target) {
  if (!is.finite(target) || target <= 0) return(1)
  power <- 10^floor(log10(target))
  choices <- c(1, 2, 5, 10) * power
  max(choices[choices <= target])
}


#' Return one finite scalar from a dashboard row, otherwise NA.
#' @keywords internal
#' @noRd
.scalarValue <- function(fd, name) {
  value <- fd[[name]]
  if (is.null(value) || !length(value) || !is.finite(value[1])) NA_real_ else as.numeric(value[1])
}


#' Format a numeric dashboard value without leaking NaN/Inf.
#' @keywords internal
#' @noRd
.formatOverlayValue <- function(x, digits = 1, signed = FALSE) {
  ans <- rep("NA", length(x))
  ok <- is.finite(x)
  fmt <- if (signed) paste0("%+.", digits, "f") else paste0("%.", digits, "f")
  ans[ok] <- sprintf(fmt, x[ok])
  ans
}


#' Resolve the final dimensions of a standalone dashboard, in pixels.
#' @keywords internal
#' @noRd
.overlayCanvasSize <- function(size, plan, candidates) {
  ribbon <- plan$dashboard == "ribbon"
  if (is.null(size)) size <- c(1280L, if (ribbon) 240L else 720L)
  if (!is.numeric(size) || !is.null(dim(size)) || length(size) != 2L ||
      any(!is.finite(size)) || any(size <= 0 | size > .Machine$integer.max | size %% 2 != 0))
    .abort("{.arg canvas.size} must be c(width, height) in positive even whole pixels.")
  columns <- switch(plan$dashboard, ribbon = length(plan$metrics),
                    `validation-compare` = nrow(candidates), 1L)
  min_width <- max(320L, 180L * columns)
  min_height <- if (ribbon) 120L else 360L
  if (size[1L] < min_width || size[2L] < min_height)
    .abort("{.arg canvas.size} must be at least {min_width} x {min_height} pixels for this dashboard.")
  as.integer(size)
}


#' Return an even positive dimension for codecs that require chroma-aligned frames.
#' @keywords internal
#' @noRd
.evenDimension <- function(x) {
  x <- max(2L, as.integer(round(x)))
  x - (x %% 2L)
}


#' Distinct body-glyph colours for up to several candidate mappings.
#' @keywords internal
#' @noRd
.candidatePalette <- function(n) {
  pal <- c("#ff453a", "#34c8c8", "#ffd60a", "#bf5af2", "#30d158")
  pal[((seq_len(max(n, 1)) - 1L) %% length(pal)) + 1L]
}
