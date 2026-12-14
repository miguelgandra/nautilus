#######################################################################################################
# Render a sensor-overlay video #######################################################################
#######################################################################################################

#' Render a sensor dashboard with or without camera footage
#'
#' @description
#' Render one deployment as a silent, full-canvas dashboard on black, or supply `video` to
#' synchronise the dashboard with camera footage. Choose a presentation layout and metrics,
#' or use a fixed validation layout to inspect sensor-axis mappings. Input data are copied.
#'
#' @param data A `nautilus_tag`, data frame or data table containing the sensor data for one deployment;
#'   alternatively, a list containing exactly one such dataset. A finite `POSIXct` column named
#'   `datetime` is required, with unique timestamps. Input is sorted on a copy. Additional required
#'   columns depend on `dashboard` and `metrics`; see
#'   Details. Processed output from [processTagData()] is recommended.
#' @param output Path of the video file to create. The parent directory must already exist. An existing
#'   file is preserved unless `overwrite = TRUE`. The source video cannot be overwritten. An `.mp4`
#'   output is recommended for the supported codecs.
#' @param video Optional path to one source video. The default `NULL` renders only the sensors.
#' @param start,end Optional finite `POSIXct` bounds on the sensor clock. By default the render spans
#'   the sensor record, restricted to available footage when supplied. The end time is exclusive.
#' @param video.start One finite `POSIXct` value giving the sensor-clock time represented by the first
#'   frame of `video`. `NULL` (default) attempts to read a UTC timestamp in `YYYYMMDD-HHMMSS` or
#'   `YYMMDD-HHMMSS` form from the file name. A value returned by [getVideoMetadata()] is recommended.
#'   Supply a non-NULL value only with footage.
#' @param dashboard Dashboard layout. `"general"` (default), `"compact"`, `"expanded"`, `"ribbon"`
#'   and `"focus"` are configurable presentation layouts. `"validation"` and
#'   `"validation-compare"` are fixed sensor-axis review layouts used by [reviewTagMapping()]. See
#'   Details.
#' @param metrics Character vector naming presentation modules in display order, or `NULL` (default) to
#'   use the preset associated with `dashboard`. Supported values are `"orientation"`, `"heading"`,
#'   `"pitch"`, `"roll"`, `"depth"`, `"vedba"`, `"vertical_velocity"`, `"paddle_speed"`,
#'   `"paddle_freq"`, `"tbf_hz_peaks"`, `"tbf_hz_wavelet"` and `"pseudo_trajectory"`. Module names
#'   must be unique after resolving `orientation`. This argument cannot be supplied for the fixed
#'   validation dashboards.
#' @param orientation Representation used when `metrics` contains `"orientation"`. `"model"` (default)
#'   draws a single three-dimensional attitude model with a heading compass and numeric heading, pitch
#'   and roll. `"dials"` replaces it with three separate gauges. This argument does not change the fixed
#'   validation dashboards.
#' @param orientation.model Species used by three-dimensional orientation modules:
#'   `"blue_shark"` (default), `"whale_shark"`, `"mako"`, `"hammerhead"`, `"manta"`,
#'   `"devil_ray"`, `"turtle"`, `"dolphin"`, `"whale"`, `"marlin"` or `"tuna"`.
#'   Each name selects its approved geometry, appearance and motion profile.
#'   The choice does not alter sensor orientation values or coordinate conventions.
#'   Presentation dashboards ignore it when `orientation = "dials"`; fixed validation
#'   dashboards use the selected model. A validated [overlayModel()] or
#'   [overlaySpeciesModel()] object can also be supplied. Use [overlaySpeciesCatalog()]
#'   to list species and motion profiles. Retired generic names `"shark"`, `"cetacean"`
#'   and `"fish"` are not aliases; select an explicit species instead.
#' @param animate Optional logical shortcut. `TRUE` enables default schematic motion when `motion` is
#'   `NULL`, or uses the supplied control. `FALSE` disables motion. `NULL` (default) leaves `motion` in
#'   control.
#' @param motion `NULL` (default) for a rigid model, or [overlayMotionControl()] to enable schematic
#'   animation. Requires a full orientation model module in a presentation dashboard; animation is
#'   unavailable in validation dashboards or when `orientation = "dials"`.
#' @param overlay.fps Dashboard updates per second of video (at least 0.1). The default is 5 for rigid
#'   dashboards. With schematic motion the default is 30 for a standalone dashboard or the source
#'   frame rate with footage. This sets the output frame rate for standalone renders. With footage
#'   the output keeps the source frame rate. Low rates can undersample schematic motion.
#' @param canvas.size Standalone output size as `c(width, height)` in even whole pixels. The
#'   default `NULL` selects 1280 x 720, or 1280 x 240 for `"ribbon"`. Minimum dimensions are
#'   320 x 360, or 320 x 120 for a ribbon. Allow at least 180 pixels per ribbon module or
#'   comparison candidate. With footage a supplied size is ignored with a warning.
#' @param max.sensor.gap Largest sensor interval, in seconds, across which orientation and motion may
#'   be interpolated (default 1). Missing estimates also break motion segments.
#' @param depth.window,activity.window Positive context windows in seconds on each side of the current
#'   frame. `depth.window` controls `"depth"` (default `300`); `activity.window` controls the other
#'   scrolling scalar modules (default `30`). Module-specific values in `metric.windows` take precedence.
#' @param metric.windows Optional named numeric vector giving context windows, in seconds on each side of
#'   the current frame, for selected scrolling modules. For example,
#'   `c(depth = 600, vedba = 20, pseudo_trajectory = 120)`. Names must identify modules selected for the
#'   current dashboard; non-scrolling modules cannot be assigned a window. Default `NULL`.
#' @param composition Method used to combine the dashboard and footage. `"beside"` (default) adds an
#'   opaque panel to the left or right of the video, increasing the output width. `"overlay"` places a
#'   transparent dashboard over the video and preserves the source width and height. With footage the `"ribbon"`
#'   dashboard requires `"overlay"`.
#' @param side Position of the dashboard: `"right"` (default) or `"left"`. In beside mode it determines
#'   panel order; in overlay mode it anchors the dashboard to that edge. It is ignored by the full-width
#'   `"ribbon"` layout.
#' @param panel.width Dashboard width in pixels, or `NULL` (default) to calculate it from the source video
#'   and selected layout. In overlay mode the automatically calculated width is limited to part of the
#'   source frame. Ignored by the full-width `"ribbon"` layout.
#' @param background.alpha Opacity of the local module backplates in overlay mode, between `0` and `1`
#'   (default `0.72`). Text, traces and indicators remain opaque, and areas outside the modules remain
#'   transparent. Ignored in beside mode.
#' @param caption Optional one-line caption for `"validation"` or `"validation-compare"`, such as the
#'   candidate mapping and reason for review. Default `NULL`.
#' @param candidates For `"validation-compare"`, a data frame with columns `label`, `pitch` and `roll`.
#'   Each row defines one candidate: `label` supplies its displayed name, while `pitch` and `roll` contain
#'   the names of the corresponding columns in `data`. Required for `"validation-compare"` and otherwise
#'   ignored.
#' @param codec Output codec family: `"hevc"` (default) or `"h264"`. HEVC generally produces smaller
#'   files and is written with the `hvc1` tag for QuickTime compatibility. H.264 has broader playback
#'   support and is preferable for distribution. The function uses a macOS hardware encoder when
#'   available and retries with the corresponding software encoder if the hardware session fails.
#' @param crf Non-negative constant-rate-factor value used by software encoders (default `23`). Lower
#'   values generally increase output quality and file size. Ignored when a macOS VideoToolbox hardware
#'   encoder is used.
#' @param overwrite Whether to overwrite an existing output (default `FALSE`). The output path must
#'   always differ from the source video.
#' @param keep.temp Logical; whether to retain the intermediate dashboard video or PNG frame
#'   directory for diagnosis (default `FALSE`).
#' @param verbose How much detail to print: `0`/`"quiet"`, `1`/`"normal"`, or `2`/`"detailed"`
#'   (default). Normal and detailed output include separate progress indicators for dashboard-frame
#'   rendering and FFmpeg encoding when the console supports live progress output. Detailed output
#'   prints each FFmpeg call as runnable R code. Use `keep.temp = TRUE` to replay it in the same session.
#' @param orientation.view `"rear"` (default) shows pitch and roll from the rear and places heading on
#'   the compass. `"world"` uses heading, pitch and roll together in a fixed north/east/down frame.
#'   It requires a full orientation model in a presentation dashboard. Frames with missing attitude
#'   or heading display an unavailable indicator. Schematic wing or tail motion is controlled
#'   independently. The default world camera is at azimuth 30 and elevation 15 degrees.
#' @param trajectory.view An [overlayTrajectoryView()] to set the camera, framing and display of the
#'   full `"pseudo_trajectory"` module. `NULL` (default) uses the original surface-referenced
#'   projection. By default, with `orientation.view = "world"`, the model uses the configured
#'   azimuth and elevation. Set `follow.heading = TRUE` in [overlayTrajectoryView()] to rotate
#'   the trajectory camera with heading during playback.
#'   Set `style = "depth"` in [overlayTrajectoryView()] for a depth-colored trail and a reference grid.
#'   `show.cardinals = TRUE` labels that grid in its own plane.
#'   A nonzero `closing.sweep` adds a closing view to a standalone video.
#' @param orientation.camera `"fixed"` (default) holds the world orientation camera at
#'   its configured azimuth and elevation, including while the trajectory camera turns.
#'   `"trajectory"` uses the trajectory camera for the orientation panel on each frame.
#'   This requires `orientation.view = "world"` and an explicit `trajectory.view`.
#'   When sharing a heading-following camera, pitch and roll are visible in the model
#'   and the compass still shows the recorded heading.
#' @param playback.speed One finite positive number giving the playback speed relative to sensor
#'   time. The default `1` plays in real time. For standalone renders, `2` plays twice as fast and
#'   `0.5` plays at half speed, with the same output frame rate. With footage, only `1` is supported.
#'
#' @details
#' ## Sensor-only previews
#'
#' Call `renderOverlayVideo(data, output)` for a silent dashboard on an opaque black canvas.
#' The dashboard uses the full frame. Wide layouts can place a leading attitude model or track
#' alongside the traces. A ribbon uses a single row of modules above the timestamp.
#' Set `dashboard = "focus", metrics = "orientation"` to inspect just the model.
#' Explicit `composition`, `side`, `background.alpha` and non-NULL `panel.width` are ignored
#' with one warning. A non-NULL `video.start` is an error.
#'
#' Each frame is drawn at the output resolution and saved as a temporary PNG. For a short
#' preview use `start` and `end`. With both bounds omitted and more than 3,600 frames, normal
#' and detailed logging show a notice before drawing. Rendering continues automatically.
#'
#' ## Time alignment and rendered interval
#'
#' With footage, `video.start` identifies the time of the first frame on the sensor clock.
#' If omitted, the file-name timestamp is interpreted as UTC. Resolve clock offsets before
#' rendering using [getVideoMetadata()] and [getVideoClockCorrections()].
#'
#' The requested bounds are clipped to the first and last sensor timestamps and, with footage,
#' the video coverage. The interval must have positive duration. At real-time speed, frames start
#' at the clipped lower bound and advance in steps of `1 / overlay.fps` up to the exclusive upper
#' bound. Standalone output duration rounds up to a whole output frame. At other speeds, the
#' duration before rounding is the sensor interval duration divided by `playback.speed`.
#' The frames are evenly spaced across the selected sensor interval and include both bounds when
#' at least two frames fit.
#' The clock shows sensor UTC and displays a speed badge at speeds other than `1`. Trace windows
#' and motion frequency readouts use sensor time. Any closing camera sweep keeps its configured
#' duration in output seconds.
#' Scalar values use the most recent sensor observation at or before the frame time.
#' Pitch is linearly interpolated. Roll and heading follow their shortest angular arc.
#' Missing values and intervals longer than
#' `max.sensor.gap` are not bridged. The timestamp shows the actual dashboard frame time in UTC.
#'
#' ## Dashboard layouts
#'
#' \describe{
#'   \item{`"general"`}{Full presentation dashboard. Its preset contains `"orientation"`, `"depth"`,
#'     `"vedba"` and `"vertical_velocity"`. It supports both composition modes.}
#'   \item{`"compact"`}{Reduced dashboard. Its preset contains `"orientation"`, `"depth"` and
#'     `"vedba"`.}
#'   \item{`"expanded"`}{Wide dashboard led by `"pseudo_trajectory"`, followed by orientation and
#'     scrolling depth and activity context. The input must normally be the output of
#'     [reconstructTrack()].}
#'   \item{`"ribbon"`}{Full-width banner, placed at the lower edge with footage. Its preset contains
#'     `"depth"`, `"vedba"` and `"vertical_velocity"`. Select up to four modules.}
#'   \item{`"focus"`}{Emphasises the first selected module and presents the remaining modules as compact
#'     current-value tiles.}
#'   \item{`"validation"`}{Fixed sensor-axis review dashboard containing one large pitch/roll attitude
#'     model, a three-axis gyroscope trace where those channels are available, and depth. Heading is
#'     intentionally omitted because roll handedness, rather than compass direction, is the relevant
#'     validation cue.}
#'   \item{`"validation-compare"`}{Fixed comparison dashboard containing one pitch/roll attitude model
#'     for each row of `candidates`, together with depth and the optional review caption.}
#' }
#'
#' ## Metric modules and input columns
#'
#' Every input requires `datetime`. Presentation modules have the following additional contracts:
#'
#' \describe{
#'   \item{`"orientation"`}{`heading`, `pitch` and `roll`, in degrees. The model represents pitch and
#'     roll; heading is shown on the accompanying compass. `orientation = "dials"` uses the same columns.}
#'   \item{`"heading"`, `"pitch"`, `"roll"`}{The identically named angular column, in degrees.}
#'   \item{`"depth"`}{`depth`, in metres.}
#'   \item{`"vedba"`}{`vedba`, in g.}
#'   \item{`"vertical_velocity"`}{`vertical_velocity`, in m/s, positive during descent and negative
#'     during ascent.}
#'   \item{`"paddle_speed"`}{`paddle_speed`, in m/s.}
#'   \item{`"paddle_freq"`}{`paddle_freq`, in Hz.}
#'   \item{`"tbf_hz_peaks"`, `"tbf_hz_wavelet"`}{The identically named tail-beat frequency estimate,
#'     in Hz.}
#'   \item{`"pseudo_trajectory"`}{`pseudo_lon` and `pseudo_lat`, in decimal degrees, and `pseudo_depth`,
#'     in metres. `heading` is optional and, where present, supplies the current-direction arrow.}
#' }
#'
#' The `"validation"` dashboard requires `depth`, `pitch` and `roll`; `gx`, `gy` and `gz` are optional.
#' `"validation-compare"` requires `depth` plus every pitch and roll column named by `candidates`.
#' A requested module with missing required columns causes an error rather than being silently omitted.
#'
#' ## Scientific and visual conventions
#'
#' Orientation modules display values already present in `data`; they do not estimate orientation or
#' verify that the inertial axes are expressed in the animal's body frame. Apply [applyAxisMapping()] and
#' [processTagData()] before interpreting the model as animal posture. The three-dimensional model is a
#' visual representation of pitch and roll, not an independent orientation estimate. Model choices are
#' deliberately schematic and are intended to provide a recognisable attitude cue rather than an
#' anatomically precise reconstruction.
#'
#' Plot limits are calculated once from the sensor subset used for the render, including context-window
#' padding, so they do not expand and contract between frames. For series with more than 20 observations,
#' scalar limits use the 0.5th and 99.5th percentiles with padding; VeDBA uses zero and its 99.5th
#' percentile; vertical velocity uses a symmetric 99.5th-percentile absolute limit. Extreme traces
#' outside those robust limits can therefore be clipped visually, while the displayed current numeric
#' value remains unchanged.
#'
#' VeDBA is shown as the raw trace plus a centred one-second moving mean used only for display. The
#' smoother does not modify `data` or any saved sensor values. Vertical velocity follows the package sign
#' convention: negative ascent is shown above zero in blue, and positive descent below zero in orange.
#' A zero line separates the two directions.
#'
#' The pseudo-trajectory is projected once into a local east/north plane in metres. Plot bounds, camera
#' angle and vertical exaggeration remain fixed for the sensor subset used for the render. Past movement
#' is solid, future context is dashed, and the current point is linked to its surface projection. Sensor
#' gaps are not bridged. The stated depth exaggeration is chosen for legibility; the display is a local
#' representation of an existing pseudo-track, not a geographic map or a new position estimate.
#'
#' ## Schematic animation and custom geometry
#'
#' `animate = TRUE` enables default motion; `motion = overlayMotionControl(...)` allows explicit
#' control of the backend, amplitude reference, maximum bend and phase. Shark/fish models bend
#' laterally, cetaceans vertically, and turtle/manta models use paired flipper/wing bending.
#' `method = "auto"` selects one backend for the full deployment, preferring positive peaks estimates
#' and otherwise wavelet. Motion requires paired numeric `tbf_hz_peaks`/`tbf_amplitude_peaks` or
#' `tbf_hz_wavelet`/`tbf_amplitude_wavelet` columns from [calculateTailBeats()].
#'
#' Frequency is integrated over the full supplied sensor record, so restricting `start`/`end` does
#' not change phase in overlapping clips. Missing estimates and long sensor gaps break a motion
#' segment; the next valid segment restarts at `phase.offset`. An explicit logical
#' `tbf_swimming = FALSE` shows a neutral model labelled as gliding. Unavailable estimates show
#' a neutral model and a dash in the frequency readout. The default amplitude reference is the 95th percentile
#' of valid positive amplitudes over the full supplied deployment. Amplitude scales the configured
#' maximum visual bend with saturation; it does not measure tail displacement or joint angle.
#' Frequency estimates do not recover actual beat phase. Keep full deployment data and use
#' `start`/`end` for reproducible comparisons between overlapping clips.
#'
#' The default rear camera uses a display-only pitch-zero rotation to compensate
#' for camera elevation before projection. Descents and ascents then
#' show symmetric signed pitch cues. Physical body rotations use x forward, y right, z down, with
#' positive pitch nose up and positive roll right side down. In world view, heading turns the model
#' clockwise around the world vertical, with zero towards north. World view uses the supplied heading
#' reference. Verify that reference before comparing the model with a corrected track.
#' Animated insets display the interpolated driving frequency below H/P/R. The
#' label is `WBF` (wingbeat frequency) for manta and devil ray presets, `FSF`
#' (flipper stroke frequency) for the turtle preset, and `TBF` (tailbeat
#' frequency) by default. During unavailable or gliding intervals, the readout
#' shows a dash after the same label. The motion input columns are the same
#' for all models.
#'
#' [overlayModel()] validates custom geometry and optional per-vertex deformation weights before
#' rendering. Geometry is prepared once and display scale stays fixed across frames. Custom meshes
#' are limited to 5000 vertices and 2000 untextured triangles. Consistent winding and simple surfaces
#' are expected: the painter's algorithm has no z-buffer and cannot resolve arbitrary intersections.
#' Model-file import, textures and skeletal rigs are outside this interface.
#'
#' ## Composition, encoding and temporary files
#'
#' Beside mode retains the source height and adds `panel.width` to its width. Overlay mode preserves both
#' source dimensions. The source video frame rate is retained, while dashboard graphics are updated at
#' `overlay.fps`. Source audio is included in the rendered interval where present.
#'
#' Rendering requires the \pkg{processx} package (>= 3.5.3) and FFmpeg on the system path.
#' With footage, the \pkg{av} package is also required.
#' Beside mode stores the dashboard as a compact video, or as PNG frames when the temporary directory
#' contains a percent sign. Overlay mode stores transparent PNG frames so their
#' alpha channel is preserved until the final FFmpeg composition. Temporary material is removed after a
#' successful or failed render unless `keep.temp = TRUE`.
#'
#' @return The `output` path, returned invisibly after the video has been written.
#'
#' @seealso [getVideoMetadata()] and [getVideoClockCorrections()] for video timing;
#'   [processTagData()] for deriving the displayed sensor metrics; [reconstructTrack()] for producing the
#'   pseudo-trajectory columns; [reviewTagMapping()] and [findValidationSegments()] for sensor-axis
#'   validation; [overlayModel()] for custom geometry and [overlayMotionControl()] for schematic motion.
#'
#' @examples
#' \dontrun{
#' tag <- processed[["PIN_CAM_01"]]
#' t0 <- min(tag$datetime)
#'
#' # Preview 15 seconds of sensor data without footage.
#' renderOverlayVideo(tag, "preview.mp4", start = t0, end = t0 + 15)
#' renderOverlayVideo(tag, "banner.mp4", end = t0 + 15, dashboard = "ribbon",
#'                    canvas.size = c(1920, 360))
#'
#' # Play 15 seconds of sensor data in about 7.5 seconds at 30 fps.
#' renderOverlayVideo(tag, "preview-2x.mp4", start = t0, end = t0 + 15,
#'                    overlay.fps = 30, playback.speed = 2)
#'
#' # With tail-beat estimates, inspect the animated model at 30 fps.
#' renderOverlayVideo(tag, "motion.mp4", end = t0 + 15, dashboard = "focus",
#'                    metrics = "orientation", animate = TRUE)
#'
#' video_metadata <- getVideoMetadata("./videos/PIN_CAM_01")
#'
#' # Render the default presentation dashboard beside the footage.
#' renderOverlayVideo(tag, "./overlay/PIN_CAM_01.mp4",
#'                    video = video_metadata$file[1],
#'                    video.start = video_metadata$start[1])
#'
#' # Place a selected set of modules directly over the video.
#' renderOverlayVideo(tag, "./overlay/PIN_CAM_01_compact.mp4",
#'                    video = video_metadata$file[1],
#'                    dashboard = "compact",
#'                    metrics = c("orientation", "depth", "vedba"),
#'                    composition = "overlay",
#'                    side = "right",
#'                    video.start = video_metadata$start[1])
#'
#' # Animate the model using estimated tail-beat frequency and amplitude.
#' # tag must include the paired tbf_hz_* and tbf_amplitude_* columns.
#' renderOverlayVideo(tag, "./overlay/PIN_CAM_01_animated.mp4",
#'                    video = video_metadata$file[1],
#'                    composition = "overlay",
#'                    animate = TRUE,
#'                    video.start = video_metadata$start[1])
#'
#' # Replace the combined orientation model with separate gauges.
#' renderOverlayVideo(tag, "./overlay/PIN_CAM_01_dials.mp4",
#'                    video = video_metadata$file[1],
#'                    orientation = "dials",
#'                    video.start = video_metadata$start[1])
#'
#' # Use a different schematic body model without changing the sensor mapping.
#' renderOverlayVideo(tag, "./overlay/PIN_CAM_01_cetacean.mp4",
#'                    video = video_metadata$file[1],
#'                    orientation.model = "dolphin",
#'                    video.start = video_metadata$start[1])
#'
#' # Give the reconstructed pseudo-trajectory priority in an expanded dashboard.
#' tracked <- reconstructTrack(list(PIN_CAM_01 = tag))
#' renderOverlayVideo(tracked[["PIN_CAM_01"]], "./overlay/PIN_CAM_01_track.mp4",
#'                    video = video_metadata$file[1],
#'                    dashboard = "expanded",
#'                    video.start = video_metadata$start[1])
#'
#' # Use a fixed oblique camera for a close-up and full attitude with or without footage.
#' renderOverlayVideo(tracked[["PIN_CAM_01"]], "./overlay/PIN_CAM_01_world.mp4",
#'                    start = t0, end = t0 + 15, dashboard = "expanded",
#'                    metrics = c("pseudo_trajectory", "depth", "orientation"),
#'                    orientation.view = "world", trajectory.view = overlayTrajectoryView())
#' }
#' @export

renderOverlayVideo <- function(data,
                               output,
                               video = NULL,
                               start = NULL,
                               end = NULL,
                               video.start = NULL,
                               dashboard = c("general", "compact", "expanded", "ribbon", "focus",
                                             "validation", "validation-compare"),
                               metrics = NULL,
                               orientation = c("model", "dials"),
                               orientation.model = "blue_shark",
                               animate = NULL,
                               motion = NULL,
                               overlay.fps = NULL,
                               canvas.size = NULL,
                               max.sensor.gap = 1,
                               depth.window = 300,
                               activity.window = 30,
                               metric.windows = NULL,
                               composition = c("beside", "overlay"),
                               side = c("right", "left"),
                               panel.width = NULL,
                               background.alpha = 0.72,
                               caption = NULL,
                               candidates = NULL,
                               codec = c("hevc", "h264"),
                               crf = 23,
                               overwrite = FALSE,
                               keep.temp = FALSE,
                               verbose = "detailed",
                               orientation.view = c("rear", "world"),
                               trajectory.view = NULL,
                               orientation.camera = c("fixed", "trajectory"),
                               playback.speed = 1) {

  start.time <- Sys.time()
  lvl <- .verbosity(verbose)
  dashboard <- match.arg(dashboard)
  orientation <- match.arg(orientation)
  orientation.view <- match.arg(orientation.view)
  orientation.camera <- match.arg(orientation.camera)
  codec <- match.arg(codec)
  standalone <- is.null(video)
  .assert_number(playback.speed, "playback.speed")
  if (playback.speed <= 0) .abort("{.arg playback.speed} must be greater than zero.")
  retimed <- playback.speed != 1
  if (retimed && !standalone)
    .abort("{.arg playback.speed} other than 1 requires a standalone render with {.code video = NULL}.")
  if (standalone) {
    if (!is.null(video.start))
      .abort("{.arg video.start} requires a source video. Use {.arg start} to select a sensor interval.")
    ignored <- c(if (!missing(composition)) "composition", if (!missing(side)) "side",
                 if (!is.null(panel.width)) "panel.width", if (!missing(background.alpha)) "background.alpha")
    if (length(ignored))
      cli::cli_warn("Ignoring {.arg {ignored}} when {.code video = NULL}. The dashboard fills the canvas.")
    composition <- "standalone"
  } else {
    .assert_string(video, "video")
    composition <- match.arg(composition)
    side <- match.arg(side)
    .assert_number(background.alpha, "background.alpha", min = 0, max = 1)
    .assert_number(panel.width, "panel.width", min = 1, null_ok = TRUE)
    if (dashboard == "ribbon" && composition != "overlay")
      .abort("The {.val ribbon} dashboard requires {.code composition = \"overlay\"} with footage.")
    if (!is.null(canvas.size))
      cli::cli_warn("Ignoring {.arg canvas.size} because {.arg video} supplies the source dimensions.")
  }
  if (!is.null(animate)) {
    .assert_flag(animate, "animate")
    if (!animate) motion <- NULL
    else if (is.null(motion)) motion <- overlayMotionControl()
  }
  .assert_number(overlay.fps, "overlay.fps", min = 0.1, null_ok = TRUE)
  .assert_number(max.sensor.gap, "max.sensor.gap", min = .Machine$double.eps)
  .assert_flag(overwrite, "overwrite")
  .assert_flag(keep.temp, "keep.temp")
  .assert_writable_file(output, "output", null_ok = FALSE)
  if (file.exists(output) && !overwrite)
    .abort("Output already exists. Choose a separate {.arg output} path or explicitly set {.code overwrite = TRUE}.")
  if (!standalone && identical(normalizePath(video, mustWork = FALSE), normalizePath(output, mustWork = FALSE)))
    .abort("The output path must differ from the source video.")
  if (!is.null(motion) && dashboard %in% c("validation", "validation-compare"))
    .abort("Schematic motion is disabled for axis-validation dashboards; use a presentation dashboard.")
  .assert_number(crf, "crf", min = 0)
  .assert_number(depth.window, "depth.window", min = 0.1)
  .assert_number(activity.window, "activity.window", min = 0.1)
  if (dashboard == "validation-compare" &&
      (is.null(candidates) || !all(c("label", "pitch", "roll") %in% names(candidates)) || !nrow(candidates)))
    .abort("{.arg candidates} (a data.frame with {.field label}/{.field pitch}/{.field roll}) is required for the compare dashboard.")
  if (dashboard %in% c("validation", "validation-compare") && !is.null(metrics))
    .abort("{.arg metrics} cannot be supplied for the fixed {.val {dashboard}} dashboard.")
  if (!standalone && !file.exists(video)) .abort("Video file not found: {.file {video}}.")
  if (!dir.exists(dirname(normalizePath(output, mustWork = FALSE)))) .abort("Output directory does not exist: {.file {dirname(output)}}.")

  # resolve the sensor data to a single data.table with the columns this dashboard needs
  if (is.list(data) && !inherits(data, "data.frame")) {
    if (length(data) != 1L)
      .abort("{.arg data} must contain exactly one deployment for video rendering.")
    data <- data[[1]]
  }
  data <- data.table::copy(data.table::as.data.table(data))
  plan <- .resolveDashboardPlan(dashboard, metrics, orientation, orientation.model, candidates,
                                depth.window, activity.window, metric.windows)
  if (!is.null(trajectory.view)) {
    if (!"pseudo_trajectory" %in% plan$metrics || (dashboard == "focus" && plan$metrics[1L] != "pseudo_trajectory"))
      .abort("{.arg trajectory.view} requires a full {.val pseudo_trajectory} module.")
    if (!inherits(trajectory.view, "nautilus_overlay_trajectory_view") || !is.list(trajectory.view))
      .abort("{.arg trajectory.view} must be created with {.fn overlayTrajectoryView}.")
    trajectory.view <- overlayTrajectoryView(trajectory.view$azimuth, trajectory.view$elevation,
                                             trajectory.view$show.surface,
                                             style = trajectory.view$style %||% "classic",
                                             reference.depth = trajectory.view$reference.depth,
                                             show.drop.line = trajectory.view$show.drop.line %||% TRUE,
                                             show.depth.legend = trajectory.view$show.depth.legend %||% TRUE,
                                             closing.sweep = trajectory.view$closing.sweep %||% 0,
                                             closing.duration = trajectory.view$closing.duration %||% 2,
                                             follow.heading = trajectory.view$follow.heading %||% FALSE,
                                             show.cardinals = trajectory.view$show.cardinals %||% FALSE)
    if (!standalone && trajectory.view$closing.sweep != 0)
      .abort("{.arg closing.sweep} requires a standalone render with {.code video = NULL}.")
    plan$trajectory.view <- trajectory.view
  }
  if (orientation.camera == "trajectory" && (orientation.view != "world" || is.null(trajectory.view)))
    .abort(paste("{.code orientation.camera = \"trajectory\"} requires",
                 "{.code orientation.view = \"world\"} and an explicit {.arg trajectory.view}."))
  has.full.model <- "orientation" %in% plan$metrics &&
    (dashboard != "focus" || plan$metrics[1L] == "orientation")
  if (orientation.view == "world") {
    if (!has.full.model)
      .abort("World {.arg orientation.view} requires a full orientation model in a presentation dashboard.")
    view <- if (is.null(trajectory.view)) overlayTrajectoryView() else trajectory.view
    plan$world.camera <- .overlayWorldCamera(view$azimuth, view$elevation)
  }
  plan$standalone <- standalone
  if (standalone) canvas.size <- .overlayCanvasSize(canvas.size, plan, candidates)
  need <- .dashboardColumns(dashboard, candidates, plan$metrics, orientation)
  if (isTRUE(trajectory.view$follow.heading)) need <- union(need, "heading")
  miss <- setdiff(need, names(data))
  if (length(miss)) .abort(c("{.arg data} is missing {cli::qty(miss)}column{?s} required by the {.val {dashboard}} dashboard: {.val {miss}}.",
                             "i" = "Pass the output of {.fn processTagData} (general) or use {.fn reviewTagMapping} (validation)."))
  data.table::setorder(data, datetime)
  if (!inherits(data$datetime, "POSIXct")) .abort("{.field datetime} in {.arg data} must be POSIXct.")
  if (!nrow(data) || any(!is.finite(as.numeric(data$datetime))) ||
      any(diff(as.numeric(data$datetime)) <= 0))
    .abort("Sensor timestamps must be finite and unique; resolve duplicate timestamps before rendering.")
  if (!is.null(motion) && !has.full.model)
    .abort("Schematic motion requires a full orientation model module in the dashboard.")
  max.angle <- if (inherits(motion, "nautilus_overlay_motion") && is.list(motion)) motion$max.angle else 0
  prepared.model <- .prepareOverlayModel(orientation.model, max.angle)
  motion <- .resolveOverlayMotion(motion, data, prepared.model)

  if (!is.null(start) && (!inherits(start, "POSIXct") || length(start) != 1L || !is.finite(as.numeric(start))))
    .abort("{.arg start} must be one finite POSIXct value or NULL.")
  if (!is.null(end) && (!inherits(end, "POSIXct") || length(end) != 1L || !is.finite(as.numeric(end))))
    .abort("{.arg end} must be one finite POSIXct value or NULL.")

  # Start on the sensor clock. A camera further limits the available interval.
  clip_lo <- max(data$datetime[1L], start)
  clip_hi <- min(data$datetime[nrow(data)], end)
  if (standalone) {
    if (is.null(overlay.fps)) overlay.fps <- if (is.null(motion)) 5 else 30
    panel_w <- canvas.size[1L]
    panel_h <- canvas.size[2L]
    plan$wide <- panel_w >= 1.25 * panel_h
    source_info <- sprintf("Sensor data only (%dx%d canvas)", panel_w, panel_h)
  } else {
    ffmpeg <- .overlayFfmpegBin()
    info <- av::av_video_info(video)
    v_fps <- info$video$framerate
    v_w <- info$video$width
    v_h <- info$video$height
    v_dur <- info$duration
    if (!is.finite(v_h) || !is.finite(v_w) || !is.finite(v_fps) || !is.finite(v_dur) ||
        v_w <= 0 || v_h <= 0 || v_fps <= 0 || v_dur <= 0)
      .abort("Could not read valid dimensions, frame rate, and duration from the source video.")
    if (v_h < 360)
      .abort(c("The source video is too short (height {v_h}px) for the dashboard panel.",
               "i" = "{.fn renderOverlayVideo} needs a video at least 360px tall."))
    if (is.null(overlay.fps)) overlay.fps <- if (is.null(motion)) 5 else v_fps
    if (is.null(video.start)) {
      video.start <- .videoStartFromFilename(video)
      if (is.null(video.start)) .abort(c("Could not determine {.arg video.start} from the file name.",
                                         "i" = "Pass {.arg video.start} (POSIXct of the first video frame) explicitly."))
    }
    if (!inherits(video.start, "POSIXct") || length(video.start) != 1L || !is.finite(as.numeric(video.start)))
      .abort("{.arg video.start} must be one finite POSIXct value.")
    clip_lo <- max(clip_lo, video.start)
    clip_hi <- min(clip_hi, video.start + v_dur)
    seek_secs <- as.numeric(difftime(clip_lo, video.start, units = "secs"))
    source_info <- sprintf("%s (%dx%d, %g fps)", basename(video), v_w, v_h, v_fps)

    if (dashboard == "ribbon") {
      panel_w <- as.integer(v_w)
      panel_h <- .evenDimension(round(v_h * 0.30))
    } else {
      factor <- switch(dashboard, expanded = 0.72, `validation-compare` = 0.85, compact = 0.45,
                       focus = 0.50, 0.55)
      panel_w <- if (is.null(panel.width)) as.integer(round(v_h * factor)) else as.integer(panel.width)
      if (composition == "overlay") panel_w <- min(panel_w, as.integer(round(v_w * 0.48)))
      panel_w <- .evenDimension(panel_w)
      panel_h <- as.integer(v_h)
    }
    if (panel_w < 180L || panel_h < 120L)
      .abort("The resolved dashboard dimensions are too small to render legibly.")
  }

  clip_dur <- as.numeric(difftime(clip_hi, clip_lo, units = "secs"))
  if (!is.finite(clip_dur) || clip_dur <= 0) {
    if (standalone)
      .abort("The requested window must span a positive duration within the sensor record.")
    .abort("The requested window does not overlap the video/sensor coverage.")
  }
  sensor_fps <- overlay.fps / playback.speed
  playback_frames <- max(1, ceiling(clip_dur * sensor_fps))
  closing_frames <- if ((trajectory.view$closing.sweep %||% 0) != 0)
    max(2, ceiling(trajectory.view$closing.duration * overlay.fps)) else 0
  if (!is.finite(playback_frames + closing_frames) || playback_frames + closing_frames > .Machine$integer.max)
    .abort("Too many frames to render. Shorten the interval with {.arg start} and {.arg end}.")
  # POSIXct subtraction can round a fractional interval just above a frame boundary.
  if (playback_frames > 1 && clip_lo + (playback_frames - 1) / sensor_fps >= clip_hi)
    playback_frames <- playback_frames - 1
  n_frames <- playback_frames + closing_frames
  output_duration <- if (standalone) n_frames / overlay.fps else clip_dur
  if (retimed) {
    speed_label <- sprintf("%g", playback.speed)
    if (speed_label == "1") speed_label <- sprintf("%.17g", playback.speed)
    plan$playback.label <- paste0(speed_label, "\u00d7")
  }
  placement <- if (standalone) "full canvas" else if (dashboard == "ribbon") "lower edge" else side
  duration_label <- if (retimed || clip_dur < 1) sprintf("%.6g s", clip_dur) else .fmt_duration(clip_dur)
  .log_header(lvl, "renderOverlayVideo", "Rendering the sensor dashboard",
              bullets = c(paste("Source:", source_info),
                          sprintf("Clip: %s for %s (%s frames)", format(clip_lo, "%H:%M:%S"),
                                  duration_label, format(playback_frames, big.mark = ",", scientific = FALSE)),
                          if (retimed) sprintf("Playback: %s, %.6g s output (%s frames)",
                                               plan$playback.label, output_duration,
                                               format(n_frames, big.mark = ",", scientific = FALSE)),
                          if (closing_frames > 0) sprintf("Closing sweep: %g s (%d frames)",
                                                         closing_frames / overlay.fps, closing_frames)),
              arrow = sprintf("Dashboard: %s \u00b7 %s \u00b7 %g fps \u00b7 %s",
                              dashboard, composition, overlay.fps, placement))
  if (standalone && is.null(start) && is.null(end) && n_frames > 3600)
    .log_attention(lvl, "Rendering the full sensor record may take considerable time and temporary disk space. ",
                   "For a shorter preview, specify start and end.")
  if (standalone) ffmpeg <- .overlayFfmpegBin(require.av = FALSE)

  # subset sensor data to the clip plus window padding (so per-frame lookups stay cheap)
  pad <- max(c(depth.window, activity.window, unname(plan$windows)), na.rm = TRUE)
  clip <- data[datetime >= clip_lo - pad & datetime <= clip_hi + pad]
  context <- .prepareOverlayContext(clip, plan, limits = c(clip_lo, clip_hi))
  clip <- context$clip

  # Prepare the dashboard clock and interpolated orientation/motion before drawing.
  frame_times <- if (retimed) seq(clip_lo, clip_hi, length.out = playback_frames) else
    clip_lo + (seq_len(playback_frames) - 1) / overlay.fps
  camera_angles <- NULL
  if (closing_frames > 0) {
    if (!isTRUE(context$trajectory$available))
      .abort("The closing sweep requires a pseudo-trajectory within the rendered interval.")
    frame_times <- c(frame_times, clip_hi)
    progress <- seq(0, 1, length.out = closing_frames)
    camera_angles <- c(rep(NA_real_, playback_frames),
                       trajectory.view$azimuth + trajectory.view$closing.sweep * progress^2 * (3 - 2 * progress))
  }
  # Full deployment integration preserves phase when start/end or plot windows change.
  pitch.cols <- unique(c("pitch", candidates$pitch))
  roll.cols <- unique(c("roll", candidates$roll))
  frame.state <- .prepareOverlayFrameState(data, frame_times, motion, max.sensor.gap,
                                           pitch.cols, roll.cols)
  if (isTRUE(trajectory.view$follow.heading)) {
    if (!isTRUE(context$trajectory$available))
      .abort("The heading-following camera requires a pseudo-trajectory within the rendered interval.")
    heading <- frame.state$frames$heading
    valid <- which(is.finite(heading))
    if (!length(valid)) .abort("{.arg follow.heading} requires finite heading data during playback.")
    # Carry the last tracked angle through missing heading frames.
    camera_angles <- c(trajectory.view$azimuth, (heading[valid] + 180) %% 360)[
      findInterval(seq_along(heading), valid) + 1L]
  }
  .checkOverlayMotionRate(frame.state, sensor_fps, if (standalone) NULL else v_fps)

  theme <- .overlayTheme(composition, background.alpha)
  draw.frame <- function(i) {
    j <- min(i, length(frame_times))
    if (!is.null(camera_angles) && is.finite(camera_angles[i])) {
      camera <- .overlayWorldCamera(camera_angles[i], trajectory.view$elevation)
      context$trajectory <- .projectObliqueTrajectory(context$trajectory, camera)
      if (orientation.camera == "trajectory") plan$world.camera <- camera
    }
    fd <- .overlayFrameData(frame.state, j, data)
    .drawPreparedOverlayDashboard(fd, clip, frame_times[j], depth.window, activity.window,
                                  theme, caption, candidates, plan, context, prepared.model, motion)
    .log_progress_step(frame_pb)
  }
  if (!standalone) {
    ps <- max(14L, round(min(panel_w, panel_h) / 30))
  } else if (dashboard == "ribbon") {
    ps <- round(min(panel_h / 12, panel_w / (18 * length(plan$metrics))))
  } else {
    # Reserve room for plot margins and labels when custom metrics add extra rows.
    height.units <- sum(context$layout$heights)
    ps <- max(8L, round(min(panel_h / max(30, 4.2 * height.units), panel_w / 22)))
  }

  preferred_encoders <- switch(codec, hevc = c("hevc_videotoolbox", "libx265"),
                                      h264 = c("h264_videotoolbox", "libx264"))
  encoders <- intersect(preferred_encoders, .ffmpegVideoEncoders(ffmpeg))
  if (!length(encoders))
    .abort("No supported {.val {codec}} encoder in {.path {ffmpeg}}. Expected {.or {.val {preferred_encoders}}}.")

  if (lvl >= 1L) .log_detail(lvl, sprintf("rendering %s dashboard frame%s at %g fps", .formatLargeNumber(n_frames),
                                          if (n_frames != 1) "s" else "", overlay.fps))
  frame_pb <- .log_progress_start(lvl, n_frames, "Rendering dashboard", min.level = 1L)
  # av_capture_graphics() builds its own unescaped png() pattern under tempdir().
  # Use our escaped sequence for either composition when the parent contains a literal '%'.
  if (composition == "beside" && !grepl("%", tempdir(), fixed = TRUE)) {
    dashboard_artifact <- tempfile("nautilus-dashboard-", fileext = ".mp4")
    if (!keep.temp) on.exit(unlink(dashboard_artifact, expand = FALSE), add = TRUE)
    tryCatch(av::av_capture_graphics(
      expr = for (i in seq_len(n_frames)) draw.frame(i),
      output = dashboard_artifact, width = panel_w, height = panel_h,
      framerate = overlay.fps, verbose = FALSE, pointsize = ps),
      finally = .log_progress_done(frame_pb))
    dashboard_input <- c("-i", dashboard_artifact)
  } else {
    # FFmpeg consumes the sequence directly, preserving the alpha channel for overlay mode.
    dashboard_artifact <- tempfile("nautilus-overlay-")
    if (!dir.create(dashboard_artifact))
      .abort("Could not create the dashboard frame directory {.path {dashboard_artifact}}.")
    if (!keep.temp) on.exit(unlink(dashboard_artifact, recursive = TRUE, expand = FALSE), add = TRUE)
    # Both png() and image2 interpret '%' in the entire path as a format specifier.
    frame_pattern <- file.path(gsub("%", "%%", dashboard_artifact, fixed = TRUE), "dashboard_%06d.png")
    png_args <- list(filename = frame_pattern, width = panel_w, height = panel_h,
                     bg = theme$canvas, pointsize = ps)
    dashboard_device <- NULL
    tryCatch({
      dashboard_device <- .openOverlayPngDevice(png_args)
      for (i in seq_len(n_frames)) draw.frame(i)
    }, finally = {
      if (!is.null(dashboard_device) && dashboard_device %in% grDevices::dev.list())
        grDevices::dev.off(dashboard_device)
      .log_progress_done(frame_pb)
    })
    dashboard_input <- c("-framerate", sprintf("%.12g", overlay.fps), "-pattern_type", "sequence",
                         "-start_number", "1", "-i", frame_pattern)
  }

  # The opaque sensor frames already have the final dimensions and frame rate.
  tag_arg <- if (codec == "hevc") c("-tag:v", "hvc1")
  if (standalone) {
    input_args <- c("-y", dashboard_input, "-map", "0:v:0", "-an")
  } else {
    if (composition == "beside") {
      stack <- if (side == "right") "[base][ov]hstack=inputs=2[vout]" else "[ov][base]hstack=inputs=2[vout]"
      filt <- sprintf("[0:v]setsar=1[base];[1:v]fps=%g,scale=%d:%d:flags=lanczos,format=rgba,setsar=1[ov];%s",
                      v_fps, panel_w, v_h, stack)
    } else {
      xy <- if (dashboard == "ribbon") c("0", "main_h-overlay_h") else
        if (side == "right") c("main_w-overlay_w", "0") else c("0", "0")
      filt <- sprintf("[0:v]setsar=1[base];[1:v]fps=%g,format=rgba,setsar=1[ov];[base][ov]overlay=x=%s:y=%s:shortest=1:format=auto[vout]",
                      v_fps, xy[1], xy[2])
    }
    input_args <- c("-y", "-ss", sprintf("%.3f", seek_secs), "-t", sprintf("%.3f", clip_dur),
                    "-i", normalizePath(video, winslash = "/"), dashboard_input,
                    "-filter_complex", filt, "-map", "[vout]", "-map", "0:a?", "-t", sprintf("%.3f", clip_dur))
  }
  destination <- file.path(normalizePath(dirname(output), winslash = "/"), basename(output))
  failures <- character()
  for (i in seq_along(encoders)) {
    enc <- encoders[i]
    quality <- if (endsWith(enc, "_videotoolbox")) c("-q:v", "60") else c("-crf", as.character(crf))
    args <- c(input_args, "-c:v", enc, quality, tag_arg, "-pix_fmt", "yuv420p",
              "-movflags", "+faststart", destination)
    result <- .runFfmpegWithProgress(ffmpeg, args, output_duration, lvl)
    if (isTRUE(result$status == 0L) && isTRUE(file.size(destination) > 0)) break
    reason <- if (nzchar(result$stderr)) result$stderr else "FFmpeg produced no stderr."
    if (isTRUE(result$status == 0L))
      reason <- paste("FFmpeg produced a missing or empty output file.", reason, sep = "\n")
    failures <- c(failures, sprintf("%s (exit status %s)\n%s", enc, result$status, reason))
    if (i == length(encoders) || isTRUE(result$status == 0L)) {
      detail <- paste(failures, collapse = "\n")
      hint <- if (keep.temp) "Retained dashboard input: {.path {dashboard_artifact}}." else
        "To replay the command, rerun with {.code keep.temp = TRUE} and {.code verbose = 'detailed'}."
      .abort(c("FFmpeg failed to create the output video (exit status {result$status}).", "{detail}", i = hint))
    }
    .log_detail(lvl, reason, "\nRetrying with ", encoders[i + 1L])
  }

  if (lvl >= 1L) {
    .log_summary(lvl)
    .log_done(lvl, "overlay video written")
    .log_arrow(lvl, "output: ", output)
    if (keep.temp) .log_arrow(lvl, "dashboard temporary files: ", dashboard_artifact)
    .log_runtime(lvl, start.time)
  }
  invisible(output)
}

# Cairo can report support yet warn and return without opening a device.
.openOverlayPngDevice <- function(args) {
  caller <- grDevices::dev.cur()
  types <- unique(c(if (capabilities("cairo")) "cairo",
                    if (capabilities("aqua")) "quartz",
                    getOption("bitmapType", "Xlib"),
                    if (.Platform$OS.type == "windows") "windows"))
  diagnostics <- character()
  for (type in types) {
    diagnostic <- "no graphics device opened"
    started <- tryCatch(
      withCallingHandlers({
        do.call(grDevices::png, c(args, list(type = type)))
        TRUE
      }, warning = function(w) {
        diagnostic <<- conditionMessage(w)
        invokeRestart("muffleWarning")
      }),
      error = function(e) {
        diagnostic <<- conditionMessage(e)
        FALSE
      })
    device <- grDevices::dev.cur()
    if (device != caller) {
      if (started) return(device)
      grDevices::dev.off(device)
    }
    diagnostics <- c(diagnostics, paste0(type, ": ", diagnostic))
  }
  .abort(c("Could not open a PNG graphics device for the dashboard.",
           i = paste(diagnostics, collapse = "\n")))
}
