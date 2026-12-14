# Tests for renderOverlayVideo(): input validation, the filename sync parser, the frame drawer, and a
# full end-to-end render (skipped unless av + ffmpeg are available) using a tiny synthetic source video.

.mk_sensor <- function(id = "A01", t0 = as.POSIXct("2020-01-01 00:00:00", tz = "UTC"), n = 60) {
  d <- data.table::data.table(
    ID = id, datetime = t0 + 0:(n - 1),
    depth = 5 + 4 * sin(seq_len(n) / n * pi), heading = (seq_len(n) * 6) %% 360,
    pitch = rnorm(n, 0, 5), roll = rnorm(n, 0, 5),
    vedba = runif(n, 0, 0.4), vertical_velocity = rnorm(n, 0, 0.3),
    paddle_speed = runif(n, 0.5, 2), paddle_freq = runif(n, 5, 20),
    tbf_hz_peaks = runif(n, 0.1, 0.8), tbf_hz_wavelet = runif(n, 0.1, 0.8),
    tbf_amplitude_peaks = rep(.2, n), tbf_amplitude_wavelet = rep(.2, n),
    ax = rnorm(n, 0, 0.1), ay = rnorm(n, 0, 0.3), az = rnorm(n, 1, 0.1),
    gx = rnorm(n, 0, 0.2), gy = rnorm(n, 0, 0.2), gz = rnorm(n, 0, 0.2))
  d[, `:=`(pseudo_lon = -16 + cumsum(cos(heading * pi / 180)) * 1e-5,
           pseudo_lat = 28 + cumsum(sin(heading * pi / 180)) * 1e-5,
           pseudo_depth = depth)]
  d
}
.theme <- list(bg = "grey12", text = "grey90", value = "#ff453a")

# the container fourcc tag of a file's video stream (NA if ffprobe is unavailable)
.vtag <- function(f) {
  ff <- Sys.which("ffprobe"); if (!nzchar(ff)) return(NA_character_)
  trimws(suppressWarnings(system2(ff, c("-v", "error", "-select_streams", "v", "-show_entries",
    "stream=codec_tag_string", "-of", "default=nk=1:nw=1", shQuote(f)), stdout = TRUE))[1])
}

test_that(".videoStartFromFilename parses a YYMMDD-HHMMSS prefix (UTC), else NULL", {
  ts <- nautilus:::.videoStartFromFilename("230831-161949_CAM0bc99448_30.mp4")
  expect_s3_class(ts, "POSIXct")
  expect_equal(ts, as.POSIXct("2023-08-31 16:19:49", tz = "UTC"))
  expect_null(nautilus:::.videoStartFromFilename("clip_without_timestamp.mp4"))
})

test_that(".fmt_duration handles sub-minute durations in seconds", {
  expect_equal(nautilus:::.fmt_duration(20), "20 s")
  expect_equal(nautilus:::.fmt_duration(125), "2 m")
})

test_that("input validation aborts clearly (before touching av/ffmpeg)", {
  vid <- tempfile(fileext = ".mp4"); file.create(vid); on.exit(unlink(vid), add = TRUE)
  out <- file.path(tempdir(), "out.mp4")
  # missing required sensor column
  expect_error(renderOverlayVideo(.mk_sensor()[, !"roll"], out, video = vid, verbose = FALSE),
               "missing column", ignore.case = TRUE)
  # missing video file
  expect_error(renderOverlayVideo(.mk_sensor(), out, video = file.path(tempdir(), "nope.mp4"), verbose = FALSE),
               "not found", ignore.case = TRUE)
  # non-existent output directory
  expect_error(renderOverlayVideo(.mk_sensor(), "/no/such/dir/out.mp4", video = vid, verbose = FALSE),
               "directory that does not exist", ignore.case = TRUE)
  # codec is a family enum, not a raw ffmpeg encoder name
  expect_error(renderOverlayVideo(.mk_sensor(), out, video = vid, codec = "libx264", verbose = FALSE),
               "should be one of", ignore.case = TRUE)
  expect_error(renderOverlayVideo(.mk_sensor(), out, video = vid, orientation.model = "penguin", verbose = FALSE),
               "must be one of", ignore.case = TRUE)
})

test_that("standalone renders require a valid canvas and a positive sensor interval", {
  sensor <- .mk_sensor(n = 3)
  t0 <- sensor$datetime[1]
  out <- tempfile(fileext = ".mp4")
  local_mocked_bindings(.overlayFfmpegBin = function(require.av) "ffmpeg", .package = "nautilus")
  expect_error(renderOverlayVideo(sensor, out, video.start = t0), "video.start")
  expect_error(renderOverlayVideo(sensor, out, start = 1), "POSIXct")
  expect_error(renderOverlayVideo(sensor, out, end = t0 - 1), "positive duration")
  expect_error(renderOverlayVideo(sensor, out, start = t0 + 1, end = t0), "positive duration")
  expect_error(renderOverlayVideo(sensor[1], out), "positive duration")
  for (size in list(720, c(640, 360, 2), c(640, Inf), c(NA, 720), c(640, 360.5),
                    c(639, 360), c(640, 359), c(640, 0), c(640, 200), c(100, 720), "HD")) {
    expect_error(renderOverlayVideo(sensor, out, canvas.size = size), "canvas.size")
  }
  expect_error(renderOverlayVideo(sensor, out, dashboard = "ribbon", canvas.size = c(320, 240)),
               "canvas.size")
})

test_that("playback speed requires a finite positive number and standalone rendering", {
  sensor <- .mk_sensor(n = 3)
  out <- tempfile(fileext = ".mp4")
  for (speed in list(0, -1, NA_real_, Inf, NULL, "2", c(1, 2))) {
    expect_error(renderOverlayVideo(sensor, out, playback.speed = speed), "playback.speed")
  }
  expect_error(renderOverlayVideo(sensor, out, video = "source.mp4", playback.speed = 2),
               "playback.speed.*video = NULL")
  expect_error(renderOverlayVideo(sensor, out, playback.speed = 1e-12), "Too many frames")
})

test_that("standalone rendering ignores explicit footage settings in one warning", {
  sensor <- .mk_sensor(n = 2)
  out <- withr::local_tempfile(fileext = ".mp4")
  local_mocked_bindings(
    .overlayFfmpegBin = function(require.av) {
      expect_false(require.av)
      "ffmpeg"
    },
    .ffmpegVideoEncoders = function(ffmpeg) "libx265",
    .drawPreparedOverlayDashboard = function(...) NULL,
    .runFfmpegWithProgress = function(ffmpeg, args, duration, lvl) {
      expect_equal(sum(args == "-i"), 1)
      expect_false(any(args %in% c("-ss", "-filter_complex", "0:a?")))
      expect_true("-an" %in% args)
      writeBin(as.raw(1), utils::tail(args, 1))
      list(status = 0L)
    }, .package = "nautilus")
  local_mocked_bindings(png = function(width, height, bg, ...) {
    expect_equal(c(width, height), c(1280, 240))
    expect_equal(bg, "#000000")
    grDevices::pdf(file = NULL)
  }, .package = "grDevices")
  warnings <- character()
  withCallingHandlers(
    renderOverlayVideo(sensor, out, dashboard = "ribbon", composition = "beside", side = "right",
                       panel.width = -1, background.alpha = 2, verbose = FALSE),
    warning = function(w) {
      warnings <<- c(warnings, conditionMessage(w))
      invokeRestart("muffleWarning")
    })
  expect_length(warnings, 1L)
  for (arg in c("composition", "side", "panel.width", "background.alpha"))
    expect_match(warnings, arg, fixed = TRUE)
  expect_error(renderOverlayVideo(sensor, out), "already exists")
  expect_no_warning(renderOverlayVideo(sensor, out, video = NULL, dashboard = "ribbon",
                                       panel.width = NULL, overwrite = TRUE, verbose = FALSE))
})

test_that("full-record notice precedes frame preparation and respects bounds and verbosity", {
  sensor <- .mk_sensor(n = 2)
  t0 <- sensor$datetime[1]
  sensor$datetime[2] <- t0 + 120
  local_mocked_bindings(
    .overlayFfmpegBin = function(require.av) "ffmpeg",
    .prepareOverlayContext = function(...) stop("reached context preparation"),
    .package = "nautilus")
  preflight <- function(fps = 30, verbose = "normal", ...) {
    messages <- capture.output(
      expect_error(renderOverlayVideo(sensor, tempfile(fileext = ".mp4"), dashboard.fps = fps,
                                      verbose = verbose, ...), "reached context preparation"),
      type = "message")
    paste(messages, collapse = " ")
  }
  expect_false(grepl("full sensor record", preflight()))
  sensor$datetime[2] <- t0 + 121
  notice <- preflight()
  expect_match(notice, "3,630 frames")
  expect_match(notice, "full sensor record")
  expect_match(notice, "start and end")
  expect_false(grepl("full sensor record", preflight(start = t0)))
  expect_false(grepl("full sensor record", preflight(end = t0 + 121)))
  expect_false(grepl("full sensor record", preflight(fps = 5)))
  fast <- preflight(playback.speed = 2)
  expect_match(fast, "121 s")
  expect_match(fast, "2\u00d7, 60.5 s output (1,815 frames)", fixed = TRUE)
  expect_false(grepl("full sensor record", fast))
  expect_match(preflight(fps = 20, playback.speed = 0.5), "full sensor record")
  expect_identical(preflight(verbose = FALSE), "")
})

test_that("standalone MP4s use the sensor frame clock, canvas and silent stream", {
  skip_if_not_installed("av")
  skip_if_not_installed("processx", "3.5.3")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  sensor <- .mk_sensor(n = 3)
  t0 <- sensor$datetime[1]
  dir <- withr::local_tempdir()
  check <- function(name, size, fps, duration, ...) {
    out <- file.path(dir, paste0(name, ".mp4"))
    result <- withVisible(renderOverlayVideo(list(sensor[3:1]), out, codec = "h264", verbose = FALSE, ...))
    expect_false(result$visible)
    expect_identical(result$value, out)
    info <- av::av_video_info(out)
    expect_equal(c(info$video$width, info$video$height), size)
    expect_equal(info$video$framerate, fps)
    expect_equal(info$duration, duration, tolerance = 0.002)
    expect_true(is.null(info$audio) || nrow(info$audio) == 0L)
  }
  check("general", c(1280, 720), 5, 2)
  check("ribbon", c(1280, 240), 5, 0.2, dashboard = "ribbon", end = t0 + 0.2)
  check("custom", c(960, 180), 10, 0.3, dashboard = "ribbon", canvas.size = c(960, 180),
        dashboard.fps = 10, start = t0 + 1.75, end = t0 + 5)
  check("animated", c(640, 360), 30, 0.2, dashboard = "focus", metrics = "orientation",
        canvas.size = c(640, 360), start = t0 - 1, end = t0 + 0.2, motion = overlayMotionControl())
})

test_that("standalone playback speed changes sensor sampling at the same encoded frame rate", {
  skip_if_not_installed("av")
  skip_if_not_installed("processx", "3.5.3")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  sensor <- .mk_sensor(n = 3)
  t0 <- sensor$datetime[1]
  prepare <- .prepareOverlayFrameState
  check.motion <- .checkOverlayMotionRate
  sampled <- NULL
  sensor.fps <- NULL
  local_mocked_bindings(
    .prepareOverlayFrameState = function(data, frame.times, ...) {
      sampled <<- frame.times
      prepare(data, frame.times, ...)
    },
    .checkOverlayMotionRate = function(state, dashboard.fps, video.fps) {
      sensor.fps <<- dashboard.fps
      check.motion(state, dashboard.fps, video.fps)
    }, .package = "nautilus")
  check <- function(speed, offsets, rate, ...) {
    out <- withr::local_tempfile(fileext = ".mp4")
    renderOverlayVideo(sensor, out, dashboard = "focus", metrics = "depth",
      canvas.size = c(640, 360), dashboard.fps = 5, playback.speed = speed,
      codec = "h264", verbose = FALSE, ...)
    info <- av::av_video_info(out)
    expect_equal(info$video$framerate, 5)
    expect_equal(info$duration, length(offsets) / 5, tolerance = 0.002)
    expect_equal(as.numeric(sampled - t0, units = "secs"), offsets, tolerance = 1e-6)
    expect_equal(sensor.fps, rate)
  }
  check(1, seq(0, 1.8, by = 0.2), 5)
  check(2, seq(0, 1.6, by = 0.4), 2.5)
  check(0.5, seq(0, 1.9, by = 0.1), 10)
  check(2, 0, 2.5, end = t0 + 0.1)
})

test_that("the speed badge sits next to the sensor clock and is hidden at real-time speed", {
  t0 <- .mk_sensor(n = 1)$datetime
  theme <- .overlayTheme("standalone")
  calls <- list()
  local_mocked_bindings(text = function(x, y, labels, ...) {
    calls[[labels]] <<- c(x = x, y = y)
  }, .package = "graphics")
  grDevices::pdf(file = NULL)
  on.exit(grDevices::dev.off(), add = TRUE)
  clock <- "2020-01-01 00:00:00.0"
  .drawTimestamp(t0, theme)
  expect_identical(calls, stats::setNames(list(c(x = 0.5, y = 0.52)), clock))
  calls <- list()
  speed <- "2\u00d7"
  .drawTimestamp(t0, theme, speed)
  expect_equal(calls[[clock]][["y"]], calls[[speed]][["y"]])
  expect_lt(calls[[clock]][["x"]], calls[[speed]][["x"]])
  calls <- list()
  speed <- "0.5\u00d7"
  .drawCaption(t0, "Validation", theme, speed)
  expect_equal(calls[[clock]][["y"]], calls[[speed]][["y"]])
  expect_gt(calls[[speed]][["y"]], calls[["Validation"]][["y"]])
})

test_that("standalone layouts draw one PNG per frame and clean up their sequences", {
  sensor <- .mk_sensor(n = 4)
  candidates <- data.frame(label = c("A", "B"), pitch = "pitch", roll = "roll")
  frame.dir <- NULL
  local_mocked_bindings(
    .overlayFfmpegBin = function(require.av) "ffmpeg",
    .ffmpegVideoEncoders = function(ffmpeg) "libx265",
    .runFfmpegWithProgress = function(ffmpeg, args, duration, lvl) {
      pattern <- args[match("-i", args) + 1L]
      frame.dir <<- dirname(sprintf(pattern, 1L))
      expect_identical(list.files(frame.dir), "dashboard_000001.png")
      writeBin(as.raw(1), utils::tail(args, 1))
      list(status = 0L)
    }, .package = "nautilus")
  draw <- function(...) {
    out <- withr::local_tempfile(fileext = ".mp4")
    renderOverlayVideo(sensor, out, end = sensor$datetime[1] + 0.1, verbose = FALSE, ...)
    expect_false(dir.exists(frame.dir))
  }
  for (dashboard in c("general", "compact", "expanded", "focus", "ribbon", "validation"))
    draw(dashboard = dashboard)
  draw(dashboard = "validation-compare", candidates = candidates)
  draw(orientation.display = "dials", canvas.size = c(540, 960))
  draw(metrics = names(.overlayMetricRegistry()), canvas.size = c(640, 360))
})

test_that("a Cairo warning without a device falls back to another PNG backend", {
  skip_if_not(capabilities("cairo"))
  withr::local_options(list(bitmapType = "cairo-png"))
  sensor <- .mk_sensor(n = 2)
  out <- withr::local_tempfile(fileext = ".mp4")
  devices <- grDevices::dev.list()
  attempts <- character()
  local_mocked_bindings(png = function(..., type) {
    attempts <<- c(attempts, type)
    if (type == "cairo") {
      warning("failed to load cairo DLL")
      return(invisible(NULL))
    }
    grDevices::pdf(file = NULL)
  }, .package = "grDevices")
  local_mocked_bindings(
    .overlayFfmpegBin = function(require.av) "ffmpeg",
    .ffmpegVideoEncoders = function(ffmpeg) "libx265",
    .runFfmpegWithProgress = function(ffmpeg, args, duration, lvl) {
      expect_identical(grDevices::dev.list(), devices)
      writeBin(as.raw(1), utils::tail(args, 1))
      list(status = 0L)
    }, .package = "nautilus")
  expect_no_warning(renderOverlayVideo(sensor, out, dashboard = "focus", metrics = "depth",
    end = sensor$datetime[1] + 0.1, verbose = FALSE))
  expect_identical(attempts, c("cairo", if (capabilities("aqua")) "quartz" else "cairo-png"))
})

test_that("failed PNG startup preserves the caller's device and the backend diagnostic", {
  sensor <- .mk_sensor(n = 2)
  out <- withr::local_tempfile(fileext = ".mp4")
  grDevices::pdf(file = NULL)
  caller <- grDevices::dev.cur()
  on.exit(if (caller %in% grDevices::dev.list()) grDevices::dev.off(caller), add = TRUE)
  frame.dir <- NULL
  local_mocked_bindings(png = function(filename, ...) {
    frame.dir <<- dirname(sprintf(filename, 1L))
    stop("bitmap backend is unavailable")
  }, .package = "grDevices")
  local_mocked_bindings(
    .overlayFfmpegBin = function(require.av) "ffmpeg",
    .ffmpegVideoEncoders = function(ffmpeg) "libx265",
    .drawPreparedOverlayDashboard = function(...) stop("unexpected dashboard drawing"),
    .runFfmpegWithProgress = function(...) stop("unexpected encoding"),
    .package = "nautilus")
  err <- expect_error(renderOverlayVideo(sensor, out, verbose = FALSE),
    "Could not open a PNG graphics device")
  expect_match(conditionMessage(err), "bitmap backend is unavailable")
  expect_identical(grDevices::dev.cur(), caller)
  expect_false(dir.exists(frame.dir))
})

test_that(".dashboardColumns lists the right required columns per dashboard", {
  expect_true(all(c("vedba", "heading") %in% nautilus:::.dashboardColumns("general")))
  expect_setequal(nautilus:::.dashboardColumns("compact", metrics = c("depth", "pitch")),
                  c("datetime", "depth", "pitch"))
  expect_true(all(c("pseudo_lon", "pseudo_lat", "pseudo_depth") %in%
                    nautilus:::.dashboardColumns("expanded")))
  # validation needs only depth + attitude (heading + accel traces were dropped in the redesign;
  # gyro gx/gy/gz are optional, used only when present)
  expect_setequal(nautilus:::.dashboardColumns("validation"), c("datetime", "depth", "pitch", "roll"))
  cand <- data.frame(label = "c1", pitch = "pitch.c1", roll = "roll.c1", stringsAsFactors = FALSE)
  expect_true(all(c("pitch.c1", "roll.c1") %in% nautilus:::.dashboardColumns("validation-compare", cand)))
})

test_that("dashboard plans resolve presets, orientation alternatives, and metric windows", {
  model <- nautilus:::.resolveDashboardPlan("general")
  expect_equal(model$metrics, c("orientation", "depth", "vedba", "vertical_velocity"))
  expect_equal(model$orientation.model, "blue_shark")

  cetacean <- nautilus:::.resolveDashboardPlan("general", orientation.model = "dolphin")
  expect_equal(cetacean$orientation.model, "dolphin")

  dials <- nautilus:::.resolveDashboardPlan("general", orientation.display = "dials")
  expect_equal(dials$metrics[1:3], c("heading", "pitch", "roll"))
  expect_false("orientation" %in% dials$metrics)

  custom <- nautilus:::.resolveDashboardPlan(
     "compact", metrics = c("depth", "paddle_speed"), metric.windows = c(depth = 120, paddle_speed = 15))
  expect_equal(custom$windows, c(depth = 120, paddle_speed = 15))
  expect_equal(model$windows, c(depth = 600, vedba = 60, vertical_velocity = 60))
  expect_equal(.resolveDashboardPlan("validation", metric.windows = 42)$windows,
               c(depth = 42, gyroscope = 42))
  expect_warning(.resolveDashboardPlan("focus", metric.windows = c(vedba = 18)), "undisplayed")
  expect_equal(.resolveDashboardPlan("expanded")$windows[1L],
               c(pseudo_trajectory = Inf))
  expect_equal(.resolveDashboardPlan("expanded", metric.windows = 90,
    trajectory.view = overlayTrajectoryControl())$windows[1L], c(pseudo_trajectory = 90))
  expect_error(.resolveDashboardPlan("general", metric.windows = c(60, 120)), "one unnamed")
  expect_error(nautilus:::.resolveDashboardPlan("general", metrics = "not_a_metric"),
               "Unknown dashboard")
  expect_error(nautilus:::.resolveDashboardPlan("general", metric.windows = c(orientation = 10)),
               "scrolling modules")
})

test_that("the compare dashboard requires a candidates spec", {
  expect_error(renderOverlayVideo(.mk_sensor(), tempfile(fileext = ".mp4"),
                                  dashboard = "validation-compare", verbose = FALSE),
               "candidates", ignore.case = TRUE)
})

test_that("a duration centers the plot and trace geometry stops at each dropout", {
  sensor <- .mk_sensor(n = 7)
  start <- sensor$datetime[1]
  sensor$datetime <- start + c(0:2, 8:11)
  sensor$depth[5L] <- NA_real_
  strokes <- fills <- list()
  local_mocked_bindings(
    lines = function(x, y, ...) { strokes[[length(strokes) + 1L]] <<- as.numeric(x - start) },
    polygon = function(x, y, ...) { fills[[length(fills) + 1L]] <<- as.numeric(x - start) },
    .package = "graphics")
  grDevices::pdf(file = NULL)
  on.exit(grDevices::dev.off(), add = TRUE)
  .drawSeriesPanel(sensor, start + 5, 12, "depth", "Depth", "m", NA_real_, .overlayTheme(),
                   invert = TRUE, fill = "blue", max.gap = .overlayGapLimit(sensor))
  expect_equal(graphics::par("usr")[1:2] - as.numeric(start), c(-1, 11))
  expect_equal(strokes, list(0:2, 10:11))
  expect_equal(fills, list(c(0:2, 2:0), c(10:11, 11:10)))
})

test_that("an oblique trajectory window clips edge geometry rather than changing the camera", {
  path <- list(datetime = c(0, 1, 2, 8, 9), edges = c(1L, 2L, 4L),
               path = cbind(c(0, 1, 2, 8, 9), 0))
  drawn <- NULL
  local_mocked_bindings(segments = function(x0, y0, x1, y1, col, ...) {
    drawn <<- list(x0 = x0, x1 = x1, col = col)
  }, .package = "graphics")
  .drawObliqueTrail(path, 0.5, 8.5, c("red", "green", "blue"), 2)
  expect_identical(drawn, list(x0 = c(0.5, 1, 8), x1 = c(1, 2, 8.5), col = c("red", "green", "blue")))
})

test_that("view controls are opt-in and require the matching full module", {
  expect_identical(formals(renderOverlayVideo)$orientation.view, quote(c("rear", "world")))
  expect_null(formals(renderOverlayVideo)$trajectory.view)
  expect_identical(formals(renderOverlayVideo)$orientation.camera, "fixed")
  expect_identical(overlayCameraControl(-105), overlayCameraControl(255))
  expect_error(overlayCameraControl(Inf), "azimuth")
  expect_error(overlayCameraControl(elevation = 91), "elevation")
  expect_equal(overlayTrajectoryControl(camera = list(azimuth = 255))$camera, overlayCameraControl(255))
  expect_false("reference.depth" %in% names(formals(overlayTrajectoryControl)))
  expect_error(overlayTrajectoryControl(reference.depth = 106), "unused argument")
  expect_error(overlayTrajectoryControl(show.legend = NA), "show.legend")
  expect_error(overlayTrajectoryControl(follow.heading = NA), "follow.heading")
  expect_false(overlayTrajectoryControl()$show.cardinal.labels)

  sensor <- .mk_sensor()
  out <- tempfile(fileext = ".mp4")
  expect_error(renderOverlayVideo(sensor, out, orientation.display = "dials", orientation.view = "world"), "full orientation")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "validation", orientation.view = "world"), "full orientation")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "focus", orientation.view = "world"), "full orientation")
  expect_error(renderOverlayVideo(sensor, out, trajectory.view = overlayTrajectoryControl()), "full.*pseudo_trajectory")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "focus", metrics = c("depth", "pseudo_trajectory"),
                                  trajectory.view = overlayTrajectoryControl()), "full.*pseudo_trajectory")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "expanded", trajectory.view = list(typo = 1)), "unknown field")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "expanded",
    trajectory.view = overlayTrajectoryControl(), orientation.camera = "trajectory"), "orientation.view")
  expect_error(renderOverlayVideo(sensor, out, dashboard = "general",
    orientation.view = "world", orientation.camera = "trajectory"), "full.*pseudo_trajectory")
})

test_that("all dashboards render a frame without error (including NA-tolerant modules)", {
  clip <- .mk_sensor()
  clip$heading[1] <- NA_real_; clip$roll[2] <- NA_real_         # NAs must not break any panel
  pdf(NULL); on.exit(grDevices::dev.off())
  model <- nautilus:::.prepareOverlayModel("blue_shark")
  draw <- function(dashboard, clip, candidates = NULL, plan = NULL) {
    if (is.null(plan)) plan <- nautilus:::.resolveDashboardPlan(dashboard)
    context <- nautilus:::.prepareOverlayContext(clip, plan)
    nautilus:::.drawPreparedOverlayDashboard(as.list(context$clip[30]), context$clip,
      clip$datetime[30], .theme, "cap", candidates, plan, context, model, NULL)
  }
  for (dashboard in c("general", "compact", "expanded", "ribbon", "focus")) {
    expect_no_error(draw(dashboard, clip))
  }
  dial_plan <- nautilus:::.resolveDashboardPlan("general", orientation.display = "dials")
  expect_no_error(draw("general", clip, plan = dial_plan))
  expect_no_error(draw("validation", clip))
  # gyro panel must degrade gracefully when the channels are absent
  expect_no_error(draw("validation", clip[, !c("gx", "gy", "gz")]))
  clip$pitch.c1 <- clip$pitch; clip$roll.c1 <- clip$roll; clip$pitch.c2 <- -clip$pitch; clip$roll.c2 <- -clip$roll
  cand <- data.frame(label = c("c1", "c2"), pitch = c("pitch.c1", "pitch.c2"), roll = c("roll.c1", "roll.c2"), stringsAsFactors = FALSE)
  expect_no_error(draw("validation-compare", clip, cand))
})

test_that("the prepared attitude drawer is NA-tolerant and draws", {
  pdf(NULL); on.exit(grDevices::dev.off())
  draw <- function(pitch, roll, model = "blue_shark", ...) {
    nautilus:::.drawPreparedAttitudeModel(list(pitch = pitch, roll = roll, heading = 270),
      nautilus:::.completeOverlayTheme(.theme), nautilus:::.prepareOverlayModel(model), NULL, ...)
  }
  expect_no_error(draw(NA_real_, NA_real_, label = "x"))
  expect_no_error(draw(15, -30, show.heading = FALSE))
  expect_no_error(draw(15, -30, show.heading = TRUE))
  for (model in overlaySpeciesCatalog()$model) {
    expect_no_error(draw(15, -30, model = model))
    expect_no_error(draw(0, 180, model = model))
  }
})

test_that("presentation panel titles share typography and depth is a separate readout", {
  clip <- .mk_sensor(n = 8)
  clip$depth <- 105.25
  plan <- .resolveDashboardPlan("expanded", c("pseudo_trajectory", "depth", "orientation"))
  plan$wide <- plan$standalone <- TRUE
  cardinals <- requireNamespace("systemfonts", quietly = TRUE) && utils::packageVersion("systemfonts") >= "1.2.0"
  plan$trajectory.view <- overlayTrajectoryControl(overlayCameraControl(255, 20), show.cardinal.labels = cardinals)
  context <- .prepareOverlayContext(clip, plan)
  captured <- list()
  local_mocked_bindings(text = function(x, y, labels, ...) {
    if (length(labels) == 1L)
      captured[[as.character(labels)]] <<- c(list(y = graphics::grconvertY(y, "user", "nfc")), list(...))
  }, .package = "graphics")
  grDevices::pdf(file = NULL, width = 12, height = 7)
  on.exit(grDevices::dev.off(), add = TRUE)
  .drawPreparedOverlayDashboard(as.list(clip[3]), clip, clip$datetime[3],
    .overlayTheme("standalone"), NULL, NULL, plan, context, .prepareOverlayModel("manta"), NULL)
  titles <- c("3D Reconstructed Trajectory", "Depth", "Orientation")
  expect_true(all(titles %in% names(captured)))
  expect_equal(unname(vapply(captured[titles], function(x) x$cex, 0)), rep(1.18, 3))
  expect_true(all(vapply(captured[titles], function(x) x$font == 2 && x$family == "sans", TRUE)))
  expect_lt(captured[["105.25 m"]]$y, captured[["Depth"]]$y)
  expect_lt(captured[["105.25 m"]]$cex, captured[["Depth"]]$cex)
  expect_identical(captured[["105.25 m"]]$font, 1)
})

test_that("the default trajectory is true scale in north, east and depth", {
  sensor <- .mk_sensor(n = 4)
  sensor$pseudo_lat <- c(0, 0, 0, 1) * 180 / (pi * 6371000)
  sensor$pseudo_lon <- c(0, 1, 1, 1) * 180 / (pi * 6371000)
  sensor$pseudo_depth <- c(100, 100, 101, 101)
  plan <- .resolveDashboardPlan("focus", "pseudo_trajectory")
  track <- .prepareOverlayContext(sensor, plan)$trajectory
  expect_identical(plan$trajectory.view, overlayTrajectoryControl())
  expected <- .prepareObliqueTrajectory(sensor, overlayTrajectoryControl())
  expect_identical(track, expected)
  expect_length(track$xlim, 2)
  expect_length(track$ylim, 2)
  expect_false("vertical_exaggeration" %in% names(track))
  camera <- track$camera
  world.steps <- rbind(c(0, 1, 0), c(0, 0, 1), c(1, 0, 0))
  expect_equal(diff(track$path), world.steps %*% cbind(camera$right, camera$up), tolerance = 1e-7)
})

test_that("the grid depth uses only the rendered clip and stays fixed with a rolling trail", {
  sensor <- .mk_sensor(n = 5)
  sensor$pseudo_depth <- c(500, 100, 160, 110, 700)
  limits <- sensor$datetime[c(2L, 4L)]
  full <- .resolveDashboardPlan("focus", "pseudo_trajectory")
  rolling <- .resolveDashboardPlan("focus", "pseudo_trajectory", metric.windows = 1)
  track <- .prepareOverlayContext(sensor, full, limits)$trajectory
  windowed <- .prepareOverlayContext(sensor, rolling, limits)$trajectory
  expect_equal(track$reference.depth, 163)
  expect_identical(windowed$floor, track$floor)
  expect_identical(windowed$xlim, track$xlim)
  expect_identical(windowed$ylim, track$ylim)
  expect_equal(track$depth.ticks, seq(100, 160, by = 20))
  sensor$pseudo_depth[2:4] <- 100
  flat <- .prepareOverlayContext(sensor, full, limits)$trajectory
  expect_equal(flat$reference.depth, 102.5)
})

test_that("trajectory axis labels stay on regular ticks while the axis reaches the exact grid depth", {
  sensor <- .mk_sensor(n = 4)
  sensor$pseudo_depth <- c(71.7, 74, 79.585, 76)
  grDevices::pdf(file = NULL, width = 8, height = 8)
  on.exit(grDevices::dev.off(), add = TRUE)
  labels.drawn <- character()
  local_mocked_bindings(text = function(x, y, labels, ...) {
    if (length(labels) > 1L) labels.drawn <<- labels
  }, .package = "graphics")
  for (follow in c(FALSE, TRUE)) {
    view <- overlayTrajectoryControl(overlayCameraControl(351, 20), follow.heading = follow)
    track <- .prepareObliqueTrajectory(sensor, view)
    expect_equal(track$reference.depth, 82.085)
    expect_equal(track$depth.ticks, seq(72, 82, by = 2))
    axis <- track$depth.axis
    expect_equal(axis[nrow(axis), 2L] - axis[nrow(axis) - 1L, 2L],
                 (82.085 - 82) * track$camera$up[3L])
    .drawPseudoTrajectory(track, sensor$datetime[2L], Inf, .overlayTheme())
    expect_identical(labels.drawn, as.character(seq(72, 82, by = 2)))
  }

  sensor$pseudo_depth <- rep(75, nrow(sensor))
  flat <- .prepareObliqueTrajectory(sensor, overlayTrajectoryControl())
  .drawPseudoTrajectory(flat, sensor$datetime[2L], Inf, .overlayTheme())
  expect_identical(labels.drawn, sprintf("%.1f", seq(75, 77.5, by = 0.5)))
})

test_that("the oblique path frames the clip in metres and preserves gaps", {
  sensor <- .mk_sensor(n = 8)
  start <- sensor$datetime[1]
  sensor$datetime <- start + c(0:4, 50:52)
  sensor$pseudo_depth <- c(1, 103, 105, 104, 1, 105, 104, 104)
  sensor$pseudo_lon[1] <- sensor$pseudo_lon[1] + 1
  view <- overlayTrajectoryControl(overlayCameraControl(255, 0))
  plan <- .resolveDashboardPlan("expanded", "pseudo_trajectory")
  plan$trajectory.view <- view
  limits <- start + c(1.25, 2.75)
  close <- .prepareOverlayContext(sensor, plan, limits)$trajectory
  expect_true(close$available)
  expect_equal(close$datetime - as.numeric(start), c(1.25, 2, 2.75))
  expect_equal(diff(close$path[, 2]), -diff(c(103.5, 105, 104.25)))
  expect_true(all(close$depth.ticks > 100))
  expect_equal(close$reference.depth, 107.5)
  expect_lt(diff(close$ylim), 10)
  expect_lt(diff(close$xlim), 10)

  gap <- .prepareObliqueTrajectory(sensor, view, start + c(1, 51))
  expect_gt(length(unique(gap$segment)), 1L)
  markers <- list()
  local_mocked_bindings(points = function(x, y, ...) { markers[[length(markers) + 1L]] <<- c(x, y) },
                        .package = "graphics")
  grDevices::pdf(file = NULL, width = 8, height = 8)
  on.exit(grDevices::dev.off(), add = TRUE)
  theme <- .overlayTheme()
  .drawPseudoTrajectory(close, start + 1.5, 10, theme)
  .drawPseudoTrajectory(close, start + 2.5, 10, theme)
  .drawPseudoTrajectory(gap, start + 20, 50, theme)
  expect_length(markers, 2L)
  expect_equal(markers[[1]], close$path[1, ] + (close$path[2, ] - close$path[1, ]) / 3)
})

test_that("arbitrary color uses a clip-wide scale independently of the grid", {
  sensor <- .mk_sensor(n = 7)
  start <- sensor$datetime[1]
  sensor$datetime <- start + c(0:3, 50:52)
  sensor$pseudo_depth <- c(200, 101, 102, 103, 104, 105, 105)
  sensor$temperature <- c(200, 11, 12, 13, 14, NA, 15)
  view <- overlayTrajectoryControl(overlayCameraControl(255, 20), color.by = "temperature",
                                   reference.marker = "drop-line")
  limits <- start + c(1, 52)
  track <- .prepareObliqueTrajectory(sensor, view, limits)
  expect_equal(track$color.scale$range, c(11, 15))
  expect_equal(track$color.scale$label, "temperature")
  expect_equal(track$reference.depth, 107.5)
  expect_equal(track$edges, c(1, 2, 4, 5))
  expect_equal(sum(track$colors == "#aab4bd"), 2L)
  expect_equal(track$footprint[1, ] - track$path[1, ], c(0, -6.5 * cos(20 * pi / 180)))
  auto <- .prepareObliqueTrajectory(sensor, overlayTrajectoryControl(), limits)
  expect_identical(auto$reference.depth, track$reference.depth)
  expect_null(auto$color.scale)
  expect_equal(auto$edges, track$edges)
  sensor$flat <- 42
  flat <- .prepareObliqueTrajectory(sensor, overlayTrajectoryControl(color.by = "flat"), limits)
  expect_null(flat$color.scale)
  expect_equal(flat$reference.depth, 107.5)
  expect_length(unique(flat$colors), 1L)
  expect_error(.prepareObliqueTrajectory(sensor, overlayTrajectoryControl(color.by = "missing"), limits), "numeric column")
  sensor$unavailable <- NA_real_
  expect_warning(.prepareObliqueTrajectory(sensor, overlayTrajectoryControl(color.by = "unavailable"), limits),
                 "No usable values")

  points <- list()
  local_mocked_bindings(points = function(x, y, ...) { points[[length(points) + 1L]] <<- c(x, y) },
                        .package = "graphics")
  grDevices::pdf(file = NULL, width = 8, height = 8)
  on.exit(grDevices::dev.off(), add = TRUE)
  theme <- .overlayTheme()
  .drawPseudoTrajectory(track, start + 1.5, 0.1, theme)
  .drawPseudoTrajectory(track, start + 20, 0.1, theme)
  expect_length(points, 2L)
  expect_equal(points[[1]], colMeans(track$footprint[1:2, ]))
  expect_equal(points[[2]], colMeans(track$path[1:2, ]))
  expect_no_error(.drawPseudoTrajectory(flat, start + 51, 0.1, theme))
})

test_that("the following camera keeps framing fixed and projects the footprint without a color scale", {
  sensor <- .mk_sensor(n = 8)
  view <- overlayTrajectoryControl(overlayCameraControl(255, 20), follow.heading = TRUE,
                                  color.by = "pseudo_depth", show.legend = FALSE)
  track <- .prepareObliqueTrajectory(sensor, view)
  turned <- .projectObliqueTrajectory(track, .overlayWorldCamera(267, 20))
  fixed <- .prepareObliqueTrajectory(sensor, overlayTrajectoryControl(overlayCameraControl(267, 20)))
  expect_equal(turned$path, fixed$path)
  expect_equal(turned$floor, fixed$floor)
  expect_equal(turned$footprint, fixed$footprint)
  expect_identical(turned$xlim, track$xlim)
  expect_identical(turned$ylim, track$ylim)
  expect_identical(turned$scale_m, track$scale_m)
  expect_null(turned$color.scale)

  shadows <- list()
  local_mocked_bindings(polygon = function(x, y, ...) { shadows[[length(shadows) + 1L]] <<- list(x, y) },
                        .package = "graphics")
  local_mocked_bindings(.drawTrajectoryColorLegend = function(...) stop("unexpected colorbar"),
                        .package = "nautilus")
  grDevices::pdf(file = NULL, width = 8, height = 8)
  on.exit(grDevices::dev.off(), add = TRUE)
  for (i in 2:3)
    .drawPseudoTrajectory(track, sensor$datetime[i], 10, .overlayTheme())
  expect_length(shadows, 2L)
  expect_equal(vapply(shadows[[1]], function(x) diff(range(x)), 0.0),
               vapply(shadows[[2]], function(x) diff(range(x)), 0.0))
  for (i in 1:2)
    expect_equal(vapply(shadows[[i]], function(x) mean(range(x)), 0.0),
                 unname(track$footprint[i + 1L, ]))
})

test_that("cardinal labels lie in the reference plane outside the corresponding edges", {
  skip_if_not_installed("systemfonts", "1.2.0")
  north <- c(-2, 4)
  east <- c(-4, 6)
  labels <- na.omit(.referencePlaneCardinals(north, east, down = 106))
  expect_true(all(labels[, 3L] == 106))
  expect_identical(unique(rownames(labels)), c("N", "S", "E", "W"))
  expect_true(all(labels[rownames(labels) == "N", 1L] > north[2L]))
  expect_true(all(labels[rownames(labels) == "S", 1L] < north[1L]))
  expect_true(all(labels[rownames(labels) == "E", 2L] > east[2L]))
  expect_true(all(labels[rownames(labels) == "W", 2L] < east[1L]))
  for (label in c("N", "S"))
    expect_equal(mean(range(labels[rownames(labels) == label, 2L])), mean(east))
  for (label in c("E", "W"))
    expect_equal(mean(range(labels[rownames(labels) == label, 1L])), mean(north))

  sensor <- .mk_sensor(n = 6)
  view <- overlayTrajectoryControl(overlayCameraControl(351, 20), follow.heading = TRUE, show.cardinal.labels = TRUE)
  prepared <- .prepareObliqueTrajectory(sensor, view)
  camera <- .overlayWorldCamera(29, 20)
  track <- .projectObliqueTrajectory(prepared, camera)
  expect_equal(track$cardinals, track$world$cardinals %*% cbind(camera$right, camera$up))
  projected <- na.omit(track$cardinals)
  expect_true(all(projected[, 1L] >= track$xlim[1L] & projected[, 1L] <= track$xlim[2L]))
  expect_true(all(projected[, 2L] >= track$ylim[1L] & projected[, 2L] <= track$ylim[2L]))
  grDevices::pdf(file = NULL, width = 8, height = 8)
  on.exit(grDevices::dev.off(), add = TRUE)
  expect_no_error(.drawPseudoTrajectory(track, sensor$datetime[3L], 10, .overlayTheme()))
})

test_that("metric ranges are robust and vertical velocity is symmetric", {
  expect_equal(nautilus:::.overlayRange(c(-0.2, 0.5, 100), "vertical_velocity")[1],
               -nautilus:::.overlayRange(c(-0.2, 0.5, 100), "vertical_velocity")[2])
  expect_equal(nautilus:::.overlayRange(c(0.1, 0.2), "vedba")[1], 0)
})

test_that("all production orientation models use approved indexed triangle meshes", {
  expect_identical(names(nautilus:::.orientationModelRegistry()),overlaySpeciesCatalog()$model)
  for(model in overlaySpeciesCatalog()$model) {
    m <- nautilus:::.prepareOverlayModel(model)
    expect_gte(length(m$faces),200L)
    expect_lte(length(m$faces),700L)
    expect_equal(length(m$faces),length(m$part))
    expect_true(all(vapply(m$faces,function(f)length(f)==3L && all(f>=1 & f<=nrow(m$vertices)),logical(1))))
    expect_true(all(is.finite(m$vertices)))
  }
  expect_length(nautilus:::.prepareOverlayModel()$faces,696L)
  for(id in c("shark","cetacean","fish","penguin"))
    expect_error(nautilus:::.prepareOverlayModel(id),"must be one of")
})

test_that("production meshes retain diagnostic anatomy and deformation profiles", {
  models <- setNames(lapply(overlaySpeciesCatalog()$model,overlaySpeciesModel),overlaySpeciesCatalog()$model)
  expect_identical(models$dolphin$rig$type,"vertical")
  expect_identical(models$whale$rig$type,"vertical")
  expect_identical(.overlay_test_authored_rig(models$turtle)$flipper.mode,"rigid")
  expect_true(all(c("body","plastron") %in% models$turtle$metadata$components$region))
  expect_true("cephalofoil" %in% models$hammerhead$metadata$components$region)
  expect_true("bill" %in% models$marlin$metadata$components$region)
  expect_equal(sum(startsWith(models$tuna$metadata$components$region,"dorsal_finlet_")),9L)
  expect_identical(models$manta$rig$type,"flippers")
})

test_that("presentation geometry shortens the orientation and timestamp rows", {
  expect_equal(nautilus:::.moduleHeight("orientation"), 2.1)
  expect_equal(nautilus:::.moduleHeight("depth"), 1.15)
})

test_that("FFmpeg progress timestamps are parsed in seconds", {
  expect_equal(nautilus:::.ffmpegProgressSeconds("01:02:03.500000"), 3723.5)
  expect_true(is.na(nautilus:::.ffmpegProgressSeconds("N/A")))
})

test_that("the 3-D attitude projection has the correct handedness (roll right-down, pitch nose-up)", {
  # Exercise the renderer's projection rather than duplicating its rotation math.
  proj <- function(pitch, roll, v) {
    model <- list(faces = list(1:3), display.scale = 1)
    vertices <- rbind(v, c(0, 0, 0), c(0, 0, -1))
    points <- nautilus:::.projectPreparedOverlayModel(model, vertices,
      nautilus:::.overlayAttitudeRotation(pitch, roll))$points
    c(xs = unname(points[1, 1]), ys = unname(points[1, 2]))
  }
  right <- c(0, 1, 0)                                       # a point on the animal's right (+y)
  nose  <- c(1, 0, 0)                                       # the nose (+x forward)
  # a positive roll (right side down): the right-side point stays on the right and moves DOWN
  expect_gt(proj(0, 30, right)["xs"], 0)                    # animal's right -> viewer's right
  expect_lt(proj(0, 30, right)["ys"], proj(0, 0, right)["ys"])   # right side drops
  # the LEFT side rises (mirror) - so a mirrored mapping would visibly bank the wrong way
  expect_gt(proj(0, 30, c(0, -1, 0))["ys"], proj(0, 0, c(0, -1, 0))["ys"])
  # a positive pitch (nose up): the nose rises on screen
  expect_gt(proj(30, 0, nose)["ys"], proj(0, 0, nose)["ys"])
  expect_lt(proj(-18, 0, nose)["ys"], proj(0, 0, nose)["ys"])
  expect_equal(proj(-18, 0, nose)["ys"], -proj(18, 0, nose)["ys"])
})

test_that("end-to-end: composites a dashboard panel beside a synthetic source video", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  t0 <- as.POSIXct("2020-01-01 00:00:00", tz = "UTC")
  src <- tempfile(fileext = ".mp4"); on.exit(unlink(src), add = TRUE)
  # a small 2 s solid-colour source video (480x720 @ 30 fps - tall enough for the dashboard)
  suppressWarnings(av::av_capture_graphics(
    { for (i in 1:60) { par(mar = c(0, 0, 0, 0)); plot.new(); rect(0, 0, 1, 1, col = "steelblue", border = NA) } },
    output = src, width = 480, height = 720, framerate = 30, verbose = FALSE))
  out <- tempfile(fileext = ".mp4"); on.exit(unlink(out), add = TRUE)
  expect_no_error(suppressWarnings(suppressMessages(
    # Required inputs first, then optional footage and timing arguments.
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), out, src, NULL, NULL, t0,
                       codec = "h264", crf = 30, verbose = FALSE))))
  expect_true(file.exists(out))
  info <- av::av_video_info(out)
  expect_equal(info$video$height, 720)
  expect_gt(info$video$width, 480)                              # source + dashboard panel
  tag <- .vtag(out)                                             # h264 muxes as avc1 (QuickTime-universal)
  if (!is.na(tag)) expect_equal(tag, "avc1")

  overlay <- tempfile(fileext = ".mp4"); on.exit(unlink(overlay), add = TRUE)
  expect_no_error(suppressWarnings(suppressMessages(
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), overlay, video = src,
                       dashboard = "compact", metrics = c("depth", "vedba", "pitch"),
                       composition = "overlay", side = "left", video.start = t0,
                       dashboard.fps = 5, codec = "h264", crf = 30, verbose = FALSE))))
  overlay_info <- av::av_video_info(overlay)
  expect_equal(overlay_info$video$width, 480)                  # transparent composition preserves source dimensions
  expect_equal(overlay_info$video$height, 720)

  manta_out <- tempfile(fileext = ".mp4"); on.exit(unlink(manta_out), add = TRUE)
  expect_no_error(suppressWarnings(suppressMessages(
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), manta_out, video = src,
                       dashboard = "general", composition = "overlay", orientation.model = "manta",
                       video.start = t0, start = t0, end = t0 + 1,
                       motion = overlayMotionControl(), dashboard.fps = 20, codec = "h264", crf = 30, verbose = FALSE))))
  expect_true(file.exists(manta_out))
  expect_equal(av::av_video_info(manta_out)$video$width, 480)
})

test_that("the shared world camera works with standalone and footage dashboards", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  sensor <- .mk_sensor(n = 3)
  sensor$heading <- c(359, 1, NA_real_)
  view <- NULL
  camera <- .overlayWorldCamera(30, 15)
  draw.dashboard <- .drawPreparedOverlayDashboard
  local_mocked_bindings(.drawPreparedOverlayDashboard = function(fd, clip, current.time, theme, caption, candidates, plan, context, model, motion) {
    expect_identical(plan$world.camera, camera)
    expect_identical(context$trajectory$camera, camera)
    expect_equal(context$trajectory$reference.depth, max(sensor$pseudo_depth) + 2.5)
    draw.dashboard(fd, clip, current.time,
                   theme, caption, candidates, plan, context, model, motion)
  }, .package = "nautilus")
  render <- function(output, ...) {
    renderOverlayVideo(sensor, output, dashboard = "expanded",
      metrics = c("pseudo_trajectory", "depth", "orientation"), orientation.model = "manta",
      orientation.view = "world", trajectory.view = view, orientation.camera = "trajectory",
      dashboard.fps = 5, codec = "h264", verbose = FALSE, ...)
  }
  output <- withr::local_tempfile(fileext = ".mp4")
  expect_no_error(render(output, canvas.size = c(640, 360)))
  info <- av::av_video_info(output)
  expect_equal(c(info$video$width, info$video$height, info$video$framerate), c(640, 360, 5))
  expect_equal(info$duration, 2, tolerance = 0.001)
  view <- overlayTrajectoryControl(overlayCameraControl(255, 15))
  camera <- .overlayWorldCamera(255, 15)
  overlaid <- withr::local_tempfile(fileext = ".mp4")
  expect_no_error(render(overlaid, video = output, video.start = sensor$datetime[1],
                         composition = "overlay"))
  video.info <- av::av_video_info(overlaid)
  expect_equal(c(video.info$video$width, video.info$video$height), c(640, 360))

})

test_that("an independent world camera works without a trajectory panel", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  sensor <- .mk_sensor(n = 3)
  output <- withr::local_tempfile(fileext = ".mp4")
  draw.dashboard <- .drawPreparedOverlayDashboard
  expected <- .overlayWorldCamera(255, 20)
  local_mocked_bindings(.drawPreparedOverlayDashboard = function(fd, clip, current.time, theme,
                                 caption, candidates, plan, context, model, motion) {
    expect_identical(plan$world.camera, expected)
    expect_null(context$trajectory)
    draw.dashboard(fd, clip, current.time, theme, caption, candidates, plan, context, model, motion)
  }, .package = "nautilus")
  renderOverlayVideo(sensor, output, dashboard = "focus", metrics = "orientation",
    orientation.view = "world", orientation.camera = overlayCameraControl(255, 20),
    canvas.size = c(640, 360), dashboard.fps = 5, codec = "h264", verbose = FALSE)
  expect_equal(av::av_video_info(output)$duration, 2, tolerance = 0.001)
})

test_that("a following trajectory camera uses wrapped heading and can share its frame with the model", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  sensor <- .mk_sensor(n = 6)
  sensor$heading <- c(NA_real_, 359, 1, NA_real_, 31, 33)
  view <- overlayTrajectoryControl(overlayCameraControl(351, 20), follow.heading = TRUE)
  output <- withr::local_tempfile(fileext = ".mp4")
  cameras <- list()
  model.cameras <- list()
  draw.dashboard <- .drawPreparedOverlayDashboard
  prepared <- .prepareObliqueTrajectory(sensor, view)
  model.camera <- .overlayWorldCamera(351, 20)
  for (azimuth in seq(0, 315, by = 45)) {
    track <- .projectObliqueTrajectory(prepared, .overlayWorldCamera(azimuth, 20))
    extent <- rbind(track$path, track$floor)
    expect_true(all(extent[, 1L] >= track$xlim[1L] & extent[, 1L] <= track$xlim[2L]))
    expect_true(all(extent[, 2L] >= track$ylim[1L] & extent[, 2L] <= track$ylim[2L]))
    expect_identical(track$depth.axis, prepared$depth.axis)
  }
  local_mocked_bindings(.drawPreparedOverlayDashboard = function(fd, clip, current.time, theme, caption, candidates, plan, context, model, motion) {
    cameras[[length(cameras) + 1L]] <<- context$trajectory$camera
    model.cameras[[length(model.cameras) + 1L]] <<- plan$world.camera
    expect_identical(context$trajectory$xlim, prepared$xlim)
    expect_identical(context$trajectory$ylim, prepared$ylim)
    draw.dashboard(fd, clip, current.time,
                   theme, caption, candidates, plan, context, model, motion)
  }, .package = "nautilus")
  render <- function(output, ...) renderOverlayVideo(sensor, output, dashboard = "expanded",
    metrics = c("pseudo_trajectory", "depth", "orientation"), trajectory.view = view,
    orientation.view = "world", canvas.size = c(640, 360), dashboard.fps = 2,
    codec = "h264", verbose = FALSE, ...)
  expected <- lapply(c(351, 351, 179, 180, 181, 181, 181, 181, 211, 212), .overlayWorldCamera, elevation = 20)
  expect_no_error(render(output))
  expect_equal(cameras, expected)
  expect_equal(model.cameras, rep(list(model.camera), length(expected)))
  expect_equal(av::av_video_info(output)$duration, 5, tolerance = 0.001)
  cameras <- model.cameras <- list()
  shared <- withr::local_tempfile(fileext = ".mp4")
  expect_no_error(render(shared, orientation.camera = "trajectory"))
  expect_equal(cameras, expected)
  expect_identical(model.cameras, cameras)
  expect_equal(av::av_video_info(shared)$duration, 5, tolerance = 0.001)
})

test_that("HEVC supports an animated custom model beside the video with the hvc1 tag", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  skip_if(!any(c("hevc_videotoolbox", "libx265") %in% .ffmpegVideoEncoders(.ffmpegBin())), "no HEVC encoder")
  t0 <- as.POSIXct("2020-01-01 00:00:00", tz = "UTC")
  src <- tempfile(fileext = ".mp4"); on.exit(unlink(src), add = TRUE)
  suppressWarnings(av::av_capture_graphics(
    { for (i in 1:30) { par(mar = c(0, 0, 0, 0)); plot.new(); rect(0, 0, 1, 1, col = "tomato", border = NA) } },
    output = src, width = 480, height = 720, framerate = 30, verbose = FALSE))
  out <- tempfile(fileext = ".mp4"); on.exit(unlink(out), add = TRUE)
  custom <- overlayModel(
    rbind(c(1, 0, 0), c(-1, .3, 0), c(-1, -.3, 0), c(-.5, 0, -.3)),
    rbind(c(1, 2, 3), c(1, 4, 2), c(1, 3, 4), c(2, 4, 3)),
    deformation = "lateral", weights = c(0, 1, 1, .5))
  suppressWarnings(suppressMessages(
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), out, video = src, video.start = t0, dashboard.fps = 20,
                       orientation.model = custom, motion = overlayMotionControl(),
                       codec = "hevc", verbose = FALSE)))
  expect_true(file.exists(out))
  expect_equal(av::av_video_info(out)$video$codec, "hevc")
  tag <- .vtag(out)
  if (!is.na(tag)) expect_equal(tag, "hvc1")                    # NOT the default hev1 (which QuickTime refuses)
})

test_that("default HEVC overlay accepts literal paths and prints a replayable FFmpeg call", {
  skip_if_not_installed("av")
  skip_if(!nzchar(Sys.which("ffmpeg")), "ffmpeg not available")
  ffmpeg <- .ffmpegBin()
  skip_if(!"libx265" %in% .ffmpegVideoEncoders(ffmpeg), "no libx265")
  # Exercise the Windows software-encoder path even on hosts that advertise VideoToolbox.
  local_mocked_bindings(.ffmpegVideoEncoders = function(ffmpeg) "libx265", .package = "nautilus")
  dir <- withr::local_tempdir(pattern = "A\u00e7ores & %PATH% ")
  # R chooses its session tempdir at startup. Exercise this path for the PNGs as well as the videos.
  local_mocked_bindings(tempdir = function(check = FALSE) dir, .package = "base")
  src <- file.path(dir, "tag's recording.mp4")
  out <- file.path(dir, "composite (right).mp4")
  processx::run(ffmpeg, c("-v", "error", "-f", "lavfi", "-i", "color=s=640x360:r=10:d=1",
                          "-f", "lavfi", "-i", "sine=duration=1", "-c:v", "mpeg4", "-c:a", "aac", src))
  sensor <- .mk_sensor(n = 3)
  render <- function(output, composition = "overlay", ...) renderOverlayVideo(sensor, output, video = src,
    video.start = sensor$datetime[1], composition = composition, metrics = "depth", dashboard.fps = 2, ...)

  replay <- NULL
  withr::with_options(list(nautilus.render.keep.temp = TRUE), {
    withCallingHandlers(render(out, verbose = "detailed"), message = function(m) {
      msg <- conditionMessage(m)
      if (startsWith(msg, "Replay in R:\n"))
        replay <<- parse(text = sub("^Replay in R:\n", "", msg))[[1L]]
      invokeRestart("muffleMessage")
    })
  })
  expect_false(is.null(replay))
  argv <- eval(replay[[3L]])
  frames <- argv[which(argv == "-i")[2L] + 1L]
  frame_dir <- dirname(sprintf(frames, 1L))
  on.exit(unlink(frame_dir, recursive = TRUE, expand = FALSE), add = TRUE)
  expect_equal(list.files(frame_dir), sprintf("dashboard_%06d.png", 1:2))
  expect_equal(argv[match("-c:v", argv) + 1L], "libx265")
  expect_equal(argv[match("-crf", argv) + 1L], "23")
  expect_equal(argv[match("-tag:v", argv) + 1L], "hvc1")
  expect_match(argv[match("-filter_complex", argv) + 1L], "overlay=x=main_w-overlay_w", fixed = TRUE)
  replay$echo <- FALSE
  expect_equal(eval(replay)$status, 0L)
  info <- av::av_video_info(out)
  expect_equal(info$video$codec, "hevc")
  expect_equal(c(info$video$width, info$video$height), c(640, 360))
  expect_gt(nrow(info$audio), 0L)

  beside <- file.path(dir, "beside.mp4")
  render(beside, composition = "beside", verbose = FALSE)
  expect_gt(av::av_video_info(beside)$video$width, 640)

  before <- list.files(tempdir(), pattern = "^nautilus-overlay-")
  error <- tryCatch(render(file.path(dir, "bad_muxer.nautilus"), verbose = FALSE), error = identity)
  expect_match(conditionMessage(error), "FFmpeg failed to create the output video")
  expect_match(conditionMessage(error), "bad_muxer.nautilus", fixed = TRUE)  # from FFmpeg's stderr
  expect_identical(list.files(tempdir(), pattern = "^nautilus-overlay-"), before)
})

test_that("encoder failures retain both attempts and retry only within the selected family", {
  skip_if_not_installed("av")
  src <- withr::local_tempfile(fileext = ".mp4")
  file.create(src)
  out <- withr::local_tempfile(fileext = ".mp4")
  sensor <- .mk_sensor(n = 3)
  encoders <- c("h264_videotoolbox", "libx264", "libx265")
  attempts <- list()
  local_mocked_bindings(.ffmpegBin = function() "ffmpeg",
    .ffmpegVideoEncoders = function(ffmpeg) encoders,
    .runFfmpegWithProgress = function(ffmpeg, args, duration, lvl) {
      attempts[[length(attempts) + 1L]] <<- args
      list(status = 1L, stderr = paste("diagnostic from attempt", length(attempts)))
    }, .package = "nautilus")
  local_mocked_bindings(av_video_info = function(...) list(
    video = list(width = 640, height = 360, framerate = 10), duration = 1),
    av_capture_graphics = function(...) NULL, .package = "av")
  render <- function() renderOverlayVideo(sensor, out, video = src, video.start = sensor$datetime[1],
                                          codec = "h264", crf = 29, verbose = FALSE)
  err <- tryCatch(render(), error = identity)
  for (i in 1:2) {
    expect_match(conditionMessage(err), paste("diagnostic from attempt", i))
    expect_equal(attempts[[i]][match("-c:v", attempts[[i]]) + 1L], encoders[i])
  }
  expect_length(attempts, 2L)
  expect_equal(attempts[[1]][match("-q:v", attempts[[1]]) + 1L], "60")
  expect_equal(attempts[[2]][match("-crf", attempts[[2]]) + 1L], "29")
  expect_false("-q:v" %in% attempts[[2]])
  expect_false("-tag:v" %in% attempts[[2]])
  encoders <- "libx264rgb"
  expect_error(render(), "No supported")
  expect_length(attempts, 2L)
})
