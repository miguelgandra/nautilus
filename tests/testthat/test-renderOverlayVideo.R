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
      expect_error(renderOverlayVideo(sensor, tempfile(fileext = ".mp4"), overlay.fps = fps,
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
        overlay.fps = 10, start = t0 + 1.75, end = t0 + 5)
  check("animated", c(640, 360), 30, 0.2, dashboard = "focus", metrics = "orientation",
        canvas.size = c(640, 360), start = t0 - 1, end = t0 + 0.2, animate = TRUE)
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
  draw(orientation = "dials", canvas.size = c(540, 960))
  draw(metrics = names(.overlayMetricRegistry()), canvas.size = c(640, 360))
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

  dials <- nautilus:::.resolveDashboardPlan("general", orientation = "dials")
  expect_equal(dials$metrics[1:3], c("heading", "pitch", "roll"))
  expect_false("orientation" %in% dials$metrics)

  custom <- nautilus:::.resolveDashboardPlan(
    "compact", metrics = c("depth", "paddle_speed"), depth.window = 300,
    activity.window = 30, metric.windows = c(depth = 120, paddle_speed = 15))
  expect_equal(custom$windows, c(depth = 120, paddle_speed = 15))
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

test_that("all dashboards render a frame without error (including NA-tolerant modules)", {
  clip <- .mk_sensor()
  clip$heading[1] <- NA_real_; clip$roll[2] <- NA_real_         # NAs must not break any panel
  pdf(NULL); on.exit(grDevices::dev.off())
  model <- nautilus:::.prepareOverlayModel("blue_shark")
  draw <- function(dashboard, clip, candidates = NULL, plan = NULL) {
    if (is.null(plan)) plan <- nautilus:::.resolveDashboardPlan(dashboard, candidates = candidates)
    context <- nautilus:::.prepareOverlayContext(clip, plan)
    nautilus:::.drawPreparedOverlayDashboard(as.list(context$clip[30]), context$clip,
      clip$datetime[30], 300, 30, .theme, "cap", candidates, plan, context, model, NULL)
  }
  for (dashboard in c("general", "compact", "expanded", "ribbon", "focus")) {
    expect_no_error(draw(dashboard, clip))
  }
  dial_plan <- nautilus:::.resolveDashboardPlan("general", orientation = "dials")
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

test_that("pseudo-trajectory preparation fixes projection, bounds, and exaggeration for the clip", {
  sensor <- .mk_sensor(n = 120)
  sensor$datetime[61:120] <- sensor$datetime[61:120] + 1000
  track <- nautilus:::.preparePseudoTrajectory(sensor)
  expect_true(track$available)
  expect_length(track$xlim, 2)
  expect_length(track$ylim, 2)
  expect_true(is.finite(track$vertical_exaggeration))
  expect_gte(track$vertical_exaggeration, 1)
  expect_lte(track$vertical_exaggeration, 8)
  expect_gt(length(unique(track$segment)), 1)                 # paths never bridge a sensor-data gap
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
                       overlay.fps = 5, codec = "h264", crf = 30, verbose = FALSE))))
  overlay_info <- av::av_video_info(overlay)
  expect_equal(overlay_info$video$width, 480)                  # transparent composition preserves source dimensions
  expect_equal(overlay_info$video$height, 720)

  manta_out <- tempfile(fileext = ".mp4"); on.exit(unlink(manta_out), add = TRUE)
  expect_no_error(suppressWarnings(suppressMessages(
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), manta_out, video = src,
                       dashboard = "general", composition = "overlay", orientation.model = "manta",
                       video.start = t0, start = t0, end = t0 + 1,
                       animate = TRUE, overlay.fps = 20, codec = "h264", crf = 30, verbose = FALSE))))
  expect_true(file.exists(manta_out))
  expect_equal(av::av_video_info(manta_out)$video$width, 480)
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
    motion = "lateral", weights = c(0, 1, 1, .5))
  suppressWarnings(suppressMessages(
    renderOverlayVideo(.mk_sensor(t0 = t0, n = 10), out, video = src, video.start = t0, overlay.fps = 20,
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
    video.start = sensor$datetime[1], composition = composition, metrics = "depth", overlay.fps = 2, ...)

  replay <- NULL
  withCallingHandlers(render(out, keep.temp = TRUE, verbose = "detailed"), message = function(m) {
    msg <- conditionMessage(m)
    if (startsWith(msg, "Replay in R:\n"))
      replay <<- parse(text = sub("^Replay in R:\n", "", msg))[[1L]]
    invokeRestart("muffleMessage")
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
