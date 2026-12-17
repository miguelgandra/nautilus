.fastloc_fixture <- function() {
  root <- tempfile()
  dep <- file.path(root, "TRACK_A")
  dir.create(file.path(dep, "CMD"), recursive = TRUE)
  time <- as.POSIXct("2024-07-12 12:00:00", tz = "UTC")
  data.table::fwrite(data.frame(dt = format(time + 0:29, "%Y-%m-%d %H:%M:%S", tz = "UTC"), depth = 1:30),
                     file.path(dep, "CMD", "sensor.csv"))
  metadata <- data.frame(ID = "TRACK_A", tag = "TestTag", type = "MS", tagging_date = time,
                         deploy_lon = -27, deploy_lat = 38, argos_ptt = "61700")
  list(root = root, dep = dep, time = time, metadata = metadata)
}

.fastloc_import <- function(f, subdir = NULL) {
  importTagData(f$dep, metadata = f$metadata, wc.subdirectory = subdir, verbose = 0,
    alignment = alignmentControl(method = "none"),
    import.mapping = data.frame(colname = c("dt", "depth"), sensor = c("datetime", "depth"), units = c("UTC", "m")))
}

.fastloc_stamp <- function(t) format(t, "%H:%M:%OS3 %d-%b-%Y", tz = "UTC", usetz = FALSE)

.fastloc_file <- function(folder, stem, t, offset = 3, error = 0.2, residual = 12, bad = 1,
                          lat = 38.1, lon = -27.00004, ptt = "61700", preamble = FALSE) {
  dir.create(folder, recursive = TRUE, showWarnings = FALSE)
  f <- file.path(folder, paste0(stem, "-FastGPS.csv"))
  d <- data.frame(Name = ptt, Day = format(t, "%d-%b-%Y", tz = "UTC"), Time = format(t, "%H:%M:%S", tz = "UTC"),
                  LocNumber = seq_along(t), Latitude = lat, Longitude = lon, Satellites = 7L,
                  check.names = FALSE)
  d[["Bad Sats"]] <- bad
  d[["Time Offset"]] <- offset
  d[["Time Error"]] <- error
  d[["Residual"]] <- residual
  d[["Range Bits"]] <- 15L
  d <- cbind(d, setNames(data.frame(1L, 123L, 2L, 321L), c("Id", "Range", "Id", "Range")))
  if (preamble) writeLines(rep(paste(rep("", ncol(d)), collapse = ","), 3L), f)
  data.table::fwrite(d, f, append = preamble, col.names = TRUE)
  f
}

.fastloc_locations <- function(folder, stem, t, type = "FastGPS", lat = 38.1, lon = -27, ptt = "61700",
                               q = "6") {
  dir.create(folder, recursive = TRUE, showWarnings = FALSE)
  f <- file.path(folder, paste0(stem, "-Locations.csv"))
  data.table::fwrite(data.frame(DeployID = ptt, Ptt = ptt, Date = .fastloc_stamp(t), Type = type,
                               Latitude = lat, Longitude = lon, Quality = q), f)
  f
}

.fastloc_manifest <- function(folder, stem, timestamp) {
  writeLines(c("Wildlife Computers", "This data was processed with version 3.0.625",
               paste0("This data was last updated on: ", timestamp, " (UTC)")),
             file.path(folder, paste0(stem, "-version.txt")))
}

.fastloc_archive <- function(folder, time, dry, stem = "out") {
  f <- file.path(folder, paste0(stem, "-Archive.csv"))
  data.table::fwrite(data.frame(Time = .fastloc_stamp(time), Dry = dry), f)
  f
}

test_that("a WC folder is selected as a unit, including a newer location-only folder", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  old <- file.path(f$dep, "active")
  newest <- file.path(f$dep, "legacy")
  older <- .fastloc_file(old, "61700-1", f$time + 5)
  .fastloc_locations(old, "61700-1", f$time + c(8.2, 20), c("FastGPS", "Argos"))
  .fastloc_archive(old, f$time + c(1, 2), 0:1)
  .fastloc_manifest(old, "61700-1", "2024-07-16 12:00:00")
  recent <- .fastloc_locations(newest, "61700-2", f$time + 10, lat = 38.2)
  .fastloc_manifest(newest, "61700-2", "2024-07-19 12:00:00")
  Sys.setFileTime(older, Sys.time() + 1000)
  Sys.setFileTime(recent, Sys.time() - 1000)
  nested <- file.path(newest, "old")
  .fastloc_file(nested, "61700-99", f$time + 14, lat = 38.9)

  expect_warning(tags <- .fastloc_import(f), "selected WC folder.*legacy.*skipped.*active")
  ancillary <- getTagMetadata(tags[[1]])$ancillary
  expect_equal(ancillary$positions$data$lat, 38.2)
  expect_identical(ancillary$positions$data$type, "FastGPS")
  expect_null(ancillary$dry)
  expect_null(ancillary$fastloc)
  expect_identical(ancillary$wc_import$used_files, recent)
  expect_true(is.na(ancillary$wc_import$archive))
  expect_setequal(ancillary$wc_import$candidates, c(old, newest))

  explicit <- getTagMetadata(.fastloc_import(f, "active")[[1]])$ancillary
  expect_identical(explicit$wc_import$folder, old)
  expect_true(any(explicit$dry$data$dry))
  expect_equal(explicit$positions$data$type, c("FastGPS", "Argos"))
  expect_equal(explicit$fastloc$snapshots$capture_datetime, f$time + 5)
  nested_import <- getTagMetadata(.fastloc_import(f, "legacy/old")[[1]])$ancillary
  expect_equal(nested_import$positions$data$lat, 38.9)
})

test_that("raw-only runs use the same verified ranking and retain only the selected captures", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  old <- .fastloc_file(folder, "61700-1", f$time + 5, lat = NA_real_, lon = NA_real_)
  raw <- .fastloc_file(folder, "61700-2", f$time + 15, lat = NA_real_, lon = NA_real_)
  expect_warning(tags <- .fastloc_import(f), "selected WC run.*61700-2.*skipped.*61700-1")
  ancillary <- getTagMetadata(tags[[1]])$ancillary
  expect_null(ancillary$positions)
  expect_equal(ancillary$fastloc$snapshots$capture_datetime, f$time + 15)
  expect_equal(ancillary$fastloc$measurements$prn, c(1, 2))
  expect_identical(ancillary$wc_import$snapshot_file, raw)
  expect_true(old %in% ancillary$wc_import$skipped_files)
})

test_that("a corroborated Locations fallback inherits the selected capture ID", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  .fastloc_file(folder, "61700-1", f$time + c(5, 25), lat = NA_real_, lon = NA_real_)
  .fastloc_locations(folder, "61700-1", f$time + 8.2)
  expect_warning(tags <- .fastloc_import(f), "using Locations after FastGPS supplied no usable solves")
  anc <- getTagMetadata(tags[[1]])$ancillary
  expect_equal(anc$positions$data$snapshot_id, anc$fastloc$snapshots$snapshot_id[1L])
  expect_equal(anc$positions$data$datetime, f$time + 8.2)
  expect_false(any(anc$fastloc$snapshots$ambiguous))
})

test_that("the newest within-folder run pairs with its own Locations file", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  .fastloc_file(folder, "61700-1", f$time + 5, lat = 39)
  .fastloc_locations(folder, "61700-1", f$time + 8.2, lat = 39)
  fast <- .fastloc_file(folder, "61700-2", f$time + 5, bad = NA, preamble = TRUE)
  loc <- .fastloc_locations(folder, "61700-2", f$time + c(8.23, 16, 20),
                             type = c("FastGPS", "FastGPS", "Argos"))
  .fastloc_file(folder, "out", f$time + 8, lat = NA, lon = NA)
  .fastloc_archive(folder, f$time + c(3, 10), 1:0)

  expect_warning(tags <- .fastloc_import(f), "selected WC run.*61700-2.*skipped.*61700-1")
  wc <- getTagMetadata(tags[[1]])$ancillary
  pos <- wc$positions$data
  expect_equal(pos$type, c("FastGPS", "FastGPS", "Argos"))
  expect_equal(pos$lon, c(-27.00004, -27, -27))
  expect_equal(as.numeric(pos$datetime - f$time), c(8.23, 16, 20), tolerance = 0.001)
  expect_equal(pos$residual, c(12, NA, NA))
  expect_equal(pos$bad_sats, rep(NA_real_, 3L))
  expect_equal(pos$satellites_used, c(6, 6, NA))
  expect_setequal(wc$wc_import$used_files, c(fast, loc))
  expect_true(any(wc$dry$data$dry))
})

test_that("run evidence and equal copies are handled across immediate WC folders", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  older <- file.path(f$dep, "old")
  first <- file.path(f$dep, "v2")
  second <- file.path(f$dep, "copy")
  .fastloc_file(older, "61700-1", f$time + 8, lat = 38.3)
  .fastloc_file(first, "61700-2", f$time + 6, lat = 38.4)
  .fastloc_file(second, "61700-2", f$time + 6, lat = 38.4, preamble = TRUE)
  .fastloc_archive(second, f$time + c(1, 2), 0:1)
  expect_warning(tags <- .fastloc_import(f), "selected WC folder.*copy.*skipped")
  wc <- getTagMetadata(tags[[1]])$ancillary
  expect_identical(wc$wc_import$folder, second)
  expect_equal(wc$positions$data$lat, 38.4)
  expect_true(any(wc$dry$data$dry))
})

test_that("unorderable runs or competing devices are reported without guessing", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  a <- file.path(f$dep, "A")
  b <- file.path(f$dep, "B")
  .fastloc_file(a, "61700-1", f$time + 8, lat = 38.3)
  .fastloc_file(b, "61700-2", f$time + 6, lat = 38.4)
  .fastloc_manifest(a, "61700-1", "2024-07-19 12:00:00")
  .fastloc_manifest(b, "61700-2", "2024-07-14 12:00:00")
  expect_warning(tags <- .fastloc_import(f), "could not select a WC folder")
  wc <- getTagMetadata(tags[[1]])$ancillary
  expect_null(wc$positions)
  expect_equal(nrow(tags[[1]]), 30L)
  expect_setequal(wc$wc_import$candidates, c(a, b))

  f$metadata$argos_ptt <- NULL
  .fastloc_file(b, "61700-2", f$time + 6, lat = 38.4, ptt = "61701")
  .fastloc_manifest(b, "61700-2", "2024-08-14 12:00:00")
  expect_warning(tags <- .fastloc_import(f), "could not select a WC folder")
  expect_null(getTagMetadata(tags[[1]])$ancillary$positions)
})

test_that("standalone FastGPS timing and cross-run fallback preserve provenance", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  .fastloc_file(folder, "61700-2", f$time + 6, bad = 2L)
  .fastloc_locations(folder, "61700-1", f$time + c(9.23, 20), c("FastGPS", "Argos"), q = "7")
  expect_warning(tags <- .fastloc_import(f), "selected WC run.*61700-2")
  pos <- getTagMetadata(tags[[1]])$ancillary$positions$data
  expect_equal(as.numeric(pos$datetime - f$time), c(9.2, 20), tolerance = 0.001)
  expect_equal(pos$type, c("FastGPS", "Argos"))
  expect_equal(pos$satellites_used, c(5, NA))
  expect_equal(pos$capture_datetime[1], f$time + 6)

  .fastloc_file(folder, "61700-2", f$time + 6, lat = NA_real_, lon = NA_real_)
  expect_warning(tags <- .fastloc_import(f), "selected WC run.*61700-1.*zero usable Fastloc fixes")
  pos <- getTagMetadata(tags[[1]])$ancillary$positions$data
  expect_equal(as.numeric(pos$datetime - f$time), c(9.23, 20), tolerance = 0.001)
  expect_true(all(is.na(pos$residual)))
})

test_that("an unsolved-only folder is visible and coordinate validation keeps genuine fixes", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  .fastloc_file(folder, "out", f$time + 8, lat = NA_real_, lon = NA_real_, preamble = TRUE)
  expect_warning(tags <- .fastloc_import(f), "snapshots present, zero usable solved Fastloc fixes")
  expect_null(getTagMetadata(tags[[1]])$ancillary$positions)
  .fastloc_locations(folder, "61700-1", f$time + c(2, 2, 5, 6),
                    c("User", "FastGPS", "FastGPS", "FastGPS"), lat = c(0, 38, 125, NA))
  expect_warning(tags <- .fastloc_import(f), "2 WC rows with invalid position or time")
  pos <- getTagMetadata(tags[[1]])$ancillary$positions$data
  expect_equal(pos$lat, 38)
  expect_identical(pos$type, "FastGPS")
})

test_that("a WC capture is aligned without shifting its saved solution time", {
  t <- as.POSIXct("2024-07-12 12:00:00", tz = "UTC")
  depth <- c(1, 0)
  primary <- data.table::data.table(datetime = t + 0:1, depth = depth)
  pos <- data.frame(datetime = t + 520, type = "FastGPS", lon = -27, lat = 38, quality = "7",
                    capture_datetime = t + 400, solution_datetime = t + 520,
                    clock_basis = "solution_utc", timing_eligible = FALSE)
  testthat::local_mocked_bindings(
    .readArchiveDepth = function(...) data.frame(t = as.numeric(t) + 0:1 + 400, depth = depth),
    .estimateClockOffset = function(...) list(status = "aligned", lag = -400),
    .package = "nautilus")
  a <- nautilus:::.alignWCClocks(primary, list(data = pos), NULL, "archive", alignmentControl())
  expect_equal(a$positions_anc$data$datetime, t)
  expect_equal(a$positions_anc$data$solution_datetime, t + 520)
  expect_equal(a$positions_anc$data$capture_datetime, t + 400)
  expect_identical(a$positions_anc$data$clock_basis, "primary")
})

test_that("Fastloc QC preserves diagnostics and retains sensor-only output paths", {
  t <- as.POSIXct("2024-07-12 12:00:00", tz = "UTC")
  d <- data.table::data.table(ID = "X", datetime = t + 0:4, depth = 0)
  meta <- nautilus:::.newNautilusMeta(); meta$id <- "X"
  meta$ancillary$positions <- list(data = data.frame(datetime = t + 0:4, type = c(rep("FastGPS", 4), "Argos"),
    lon = -27, lat = 38, quality = "7", satellites_used = c(7, 7, 4, 7, NA),
    residual = c(35, 1, 1, NA, 500), time_error_s = c(2, -15, 2, NA, 50)))
  x <- nautilus:::new_nautilus_tag(d, meta)
  expect_warning(res <- filterLocations(x, min.satellites = 5, max.residual = 35, max.time.error.s = 10,
                                        verbose = 0), "residual missing for 1")
  pos <- getTagMetadata(res[[1]])$ancillary$positions
  expect_equal(pos$data$type, c("FastGPS", "Argos"))
  expect_equal(pos$data$residual, c(NA, 500))
  expect_equal(pos$rejected$reason, c("residual", "time_error", "satellite"))
  expect_equal(nrow(getTagMetadata(x)$ancillary$positions$data), 5L)

  out <- tempfile(); dir.create(out); on.exit(unlink(out, recursive = TRUE))
  meta$ancillary$positions <- NULL
  bare <- nautilus:::new_nautilus_tag(data.table::copy(d), meta)
  path <- filterLocations(bare, max.residual = 35, output.dir = out, return.data = FALSE, verbose = 0)
  expect_length(path, 1L)
  expect_equal(nrow(readRDS(path)), 5L)
})

test_that("Fastloc satellite count and Argos class receive different error radii", {
  radii <- reconstructTrackControl()$anchor.error.radii
  expect_equal(nautilus:::.anchorRadius("3", radii, type = "FastGPS"), unname(radii[["FastGPS"]]))
  expect_equal(nautilus:::.anchorRadius("3", radii, type = "Argos"), unname(radii[["3"]]))
})

test_that("a reused filename stem does not validate mismatched Locations fixes", {
  f <- .fastloc_fixture()
  on.exit(unlink(f$root, recursive = TRUE))
  folder <- file.path(f$dep, "WC")
  .fastloc_file(folder, "61700-2", f$time + 6)
  .fastloc_locations(folder, "61700-2", f$time + c(9.2, 20), c("FastGPS", "Argos"), lat = 39)
  expect_warning(tags <- .fastloc_import(f), "could not corroborate a FastGPS/Locations pair")
  pos <- getTagMetadata(tags[[1]])$ancillary$positions$data
  expect_equal(pos$type, c("FastGPS", "Argos"))
  expect_equal(pos$lat, c(38.1, 39))
  expect_equal(pos$residual, c(12, NA))
})

test_that("out-of-window and unresolved WC times cannot become sensor anchors", {
  t <- as.POSIXct("2024-07-12 12:00:00", tz = "UTC")
  m <- nautilus:::.newNautilusMeta(); m$id <- "X"
  fixes <- data.frame(datetime = t + c(-60, 2, 3), type = "FastGPS", lon = -27, lat = 38,
                      quality = "7", timing_eligible = c(TRUE, FALSE, TRUE))
  m$ancillary$positions <- list(data = fixes)
  d <- nautilus:::new_nautilus_tag(data.table::data.table(ID = "X", datetime = t + 0:4, depth = 1), m)
  anchored <- nautilus:::.withPositionColumns(d)
  expect_equal(anchored$datetime[which(anchored$position_type == "FastGPS")], t + 3)
  surface <- nautilus:::.gatherSurfaceEvidence(d$depth, d$datetime, NULL, fixes,
                                               depthDriftControl(surface.evidence = "gps"))
  expect_equal(surface$anchors$time, as.numeric(t + 3))
})
