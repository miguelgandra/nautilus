# Derived from the CEiiA LITE export shape in JAM_Nautilus, with synthetic readings.
.oxygenFixture <- function() {
  folder <- tempfile("JAM_Oxy_")
  dir.create(file.path(folder, "data"), recursive = TRUE)
  path <- file.path(folder, "data", "lite.csv")
  header <- paste(c("Date", "Bat (V)", "Bat (%)", "Ax (g)", "Ay (g)", "Az (g)",
                    "Gx (\u00b0/s)", "Gy (\u00b0/s)", "Gz (\u00b0/s)", "Mx (\u00b5T)", "My (\u00b5T)", "Mz (\u00b5T)",
                    "Velocity (ticks/s)", "Oxygen (umol/L)", "Oxygen (% air sat.)", "Oxygen (dphi - m\u00ba)",
                    "Oxygen status", "Oxygen signal intensity (mV)", "Oxygen ambient light (mV)",
                    "Pressure (bar)", "Temperature (\u00baC)", "Depth (m)"), collapse = ",")
  row <- function(time, ox = rep("", 6L), tpd = c(1.2, 20, 2)) {
    paste(c(paste("25/8/29", time), 4, 99, 0.1, 0.2, 1, 1, 2, 3, 10, 20, 30, 12, ox, tpd), collapse = ",")
  }
  lines <- c(header, row("16:05:06:949"), row("16:05:06:000", c(258, 104, 22, 0, 250, 1)),
             row("16:05:07:046", c("NaN", "NaN"), c(5.2, 18.3, 42)),
             row("16:05:17:000", c(260, 107, 21, 1, 230, 2)),
             row("16:05:27:000", c(-300, -300, 11, 29, 0.1, 3)),
             row("16:05:37:000", c(900, 400, 22, 4, 250, 4)),
             row("16:05:47:000", c(240, 101, 22, 0, 250, 2)), row("16:05:47:050", tpd = NULL))
  .write_crlf(enc2utf8(lines), path)
  writeLines(c("sampleRate,utc,sensorStatus,beginDate,endDate", "20,0,dissolved ox/,25/8/29 16:05:06:000,"),
             file.path(dirname(path), "lite_resume.csv"))
  md <- data.frame(ID = basename(folder), tag = "CEiiA", tagging_date = as.POSIXct("2025-08-29 16:00", tz = "UTC"),
                   deploy_lat = 37, deploy_lon = -25)
  list(folder = folder, path = path, md = md, lines = lines)
}

test_that("CEiiA imports oxygen observations, status, short rows and clock repairs", {
  f <- .oxygenFixture()
  tag <- importTagData(f$folder, sensor.subdirectory = "data", format = "auto", metadata = f$md,
                        required.sensors = c("oxygen", "oxygen_sat"), verbose = "quiet")[[1L]]
  expect_s3_class(tag, "nautilus_tag")
  expect_equal(nrow(tag), 8L)
  expect_equal(tag$oxygen, c(NA, 258, NA, 260, NA, NA, 240, NA))
  expect_equal(tag$oxygen_sat, c(NA, 104, NA, 107, NA, NA, 101, NA))
  expect_equal(tag$paddle_freq[2L], 12)
  expect_equal(tag$depth[c(3L, 8L)], c(42, NA))
  expect_equal(tag$temp[3L], 18.3)
  expect_equal(tag$datetime[2L], as.POSIXct("2025-08-29 16:05:07", tz = "UTC"))
  meta <- getTagMetadata(tag)
  qc <- meta$ancillary$oxygen_qc$data
  expect_equal(qc$status, c(0, 1, 29, 4, 0))
  expect_identical(qc$quality, c("ok", "flagged", "invalid", "invalid", "ok"))
  expect_equal(qc$oxygen_raw, c(258, 260, -300, 900, 240))
  expect_equal(qc$signal_mv[2L], 230)
  expect_identical(qc$clock_text[1L], "25/8/29 16:05:06:000")
  expect_equal(meta$sidecar$sample_rate, 20)
  expect_equal(meta$processing[[1L]]$export$ceiia_files[[1L]]$recovered_csv_rows, 2)
  expect_equal(meta$processing[[1L]]$export$ceiia_files[[1L]]$timestamp_carries, 1)

  integrity <- checkSensorIntegrity(tag, checks = "oxygen.status", apply = TRUE,
                                    apply.severity = "warning", verbose = "quiet")
  expect_equal(integrity$issues$metric, 3)
  expect_match(integrity$issues$message, "2 invalid and 1 flagged")
  expect_identical(integrity$curated_data[[1L]]$oxygen, tag$oxygen)
  expect_identical(getTagMetadata(integrity$curated_data[[1L]])$ancillary$oxygen_qc$data, qc)

  corrected <- importTagData(f$folder, sensor.subdirectory = "data", format = "cats", metadata = f$md,
                             clock.corrections = data.frame(ID = f$md$ID, clock_correction_s = 2),
                             verbose = "quiet")[[1L]]
  shifted <- getTagMetadata(corrected)$ancillary$oxygen_qc$data
  expect_equal(shifted$datetime, qc$datetime + 2)
  expect_identical(shifted$clock_text, qc$clock_text)
})

test_that("CEiiA LITE oxygen imports handle UTF-8 BOM and Latin-1 headers", {
  f <- .oxygenFixture()
  on.exit(unlink(f$folder, recursive = TRUE), add = TRUE)
  variants <- list(
    utf8_bom = enc2utf8(c(paste0("\ufeff", f$lines[1L]), f$lines[-1L])),
    latin1 = iconv(f$lines, from = "UTF-8", to = "latin1")
  )
  for (lines in variants) {
    .write_crlf(lines, f$path)
    expect_warning(tags <- importTagData(f$folder, sensor.subdirectory = "data", format = "auto",
                                         metadata = f$md, required.sensors = c("oxygen", "oxygen_sat"),
                                         verbose = "quiet"), NA)
    expect_named(tags, basename(f$folder))
    tag <- tags[[1L]]
    expect_equal(nrow(tag), 8L)
    expect_equal(tag$oxygen, c(NA, 258, NA, 260, NA, NA, 240, NA))
    expect_equal(tag$oxygen_sat, c(NA, 104, NA, 107, NA, NA, 101, NA))
    export <- getTagMetadata(tag)$processing[[1L]]$export$ceiia_files[[1L]]
    expect_equal(export$recovered_csv_rows, 2)
    expect_equal(export$timestamp_carries, 1)
  }
})

test_that("ambiguous short oxygen CSV rows fail visibly instead of truncating the import", {
  f <- .oxygenFixture()
  .write_crlf(c(f$lines[1:4], "25/8/29 16:05:08:000,4,99"), f$path)
  args <- list(f$folder, sensor.subdirectory = "data", format = "cats", metadata = f$md, verbose = "quiet")
  expect_warning(tags <- do.call(importTagData, args), "unrecognised CEiiA row layout")
  expect_length(tags, 0L)
})

test_that("custom mass concentration is normalised and saturation requires its own units", {
  f <- .oxygenFixture()
  .write_crlf(c("Date,O2,Sat", "2025-08-29 16:00:00,7.9995,110", "2025-08-29 16:00:10,8.0,111"), f$path)
  mapping <- data.frame(colname = c("O2", "Sat"), sensor = c("oxygen", "oxygen_sat"),
                        units = c("mg/L", "% air sat."))
  args <- list(f$folder, sensor.subdirectory = "data", metadata = f$md, import.mapping = mapping, verbose = "quiet")
  tag <- do.call(importTagData, args)[[1L]]
  expect_equal(tag$oxygen[1L], 250)
  expect_equal(tag$oxygen_sat[1L], 110)
  args$import.mapping$units[2L] <- "umol/L"
  expect_error(do.call(importTagData, args), "for oxygen_sat")
})

test_that("regularisation retains sparse oxygen even when an IMU row shares its slot", {
  seconds <- sort(c(seq(0, 60, by = 0.05), 10.02))
  t0 <- as.POSIXct("2025-08-29 16:00:00", tz = "UTC")
  x <- buildTagData(data.frame(datetime = t0 + seconds, depth = 2 + sin(seconds),
                               ax = sin(seconds) * 0.1, ay = cos(seconds) * 0.1, az = 1,
                               oxygen = ifelse(seconds == 10.02, 249, ifelse(seconds == 40, 265, NA_real_)),
                               oxygen_sat = ifelse(seconds == 10.02, 101, ifelse(seconds == 40, 109, NA_real_))),
                    id = "OXYGEN_GRID", verbose = "quiet")
  grid <- regularizeTimeSeries(x, time.threshold = 0.01, verbose = "quiet")[[1L]]
  expect_equal(grid$oxygen[is.finite(grid$oxygen)], c(249, 265))
  expect_equal(as.numeric(grid$datetime[is.finite(grid$oxygen)] - t0), c(10, 40))
  expect_equal(getTagMetadata(grid)$processing[[2L]]$oxygen_grid$oxygen[["collisions"]], 0L)
  result <- suppressWarnings(processTagData(grid, downsample.to = 1, verbose = "quiet"))[[1L]]
  expect_equal(result$oxygen[is.finite(result$oxygen)], c(249, 265))
  expect_equal(result$oxygen_sat[is.finite(result$oxygen_sat)], c(101, 109))
  expect_false(any(is.nan(result$oxygen)))
  summary <- summarizeTagData(result, verbose = "quiet")
  expect_equal(summary$oxygen_mean, 257)
  expect_equal(summary$oxygen_n, 2)
})

test_that("oxygen quality checks use optode time steps and leave masked readings missing", {
  t0 <- as.POSIXct("2025-08-29 16:00:00", tz = "UTC")
  n <- 203
  x <- data.frame(datetime = t0 + seq_len(n) - 1L, oxygen = rep(NA_real_, n))
  x$oxygen[c(1, 11, 21, 31, 41, 181, 191, 201)] <- c(200, 201, 350, 203, 204, 100, 101, 102)
  tag <- buildTagData(x, id = "OXYGEN_QC", verbose = "quiet")
  result <- checkSensorQuality(tag, sensors = list(oxygen = anomalyControl(rate.threshold = 5, sensor.resolution = 0.01)),
                               apply = TRUE, verbose = "quiet")
  expect_true(is.na(result$curated_data[[1L]]$oxygen[21L]))
  expect_equal(result$curated_data[[1L]]$oxygen[181L], 100)
  expect_equal(sum(is.finite(result$curated_data[[1L]]$oxygen)), 7)
  expect_equal(nautilus:::.defaultColorLabel("oxygen"), "Dissolved oxygen (\u00b5mol/L)")
  expect_equal(nautilus:::.timeAtDepthBins(tag$oxygen, as.numeric(tag$datetime), c(0, 400), 3)$time, 80)
})

test_that("configurable physical limits also screen sparse oxygen readings", {
  dt <- as.POSIXct("2025-08-29", tz = "UTC") + 0:9
  oxygen <- c(200, NA, 500, NA, 210, NA, -5, NA, 220, NA)
  sat <- c(100, NA, 180, NA, 105, NA, 106, NA, 107, NA)
  d <- data.frame(ID = "OX_BOUNDS", datetime = dt, oxygen = oxygen, oxygen_sat = sat)
  out <- checkSensorQuality(d, sensors = list(
    oxygen = anomalyControl(1, 0.01, valid.range = c(0, 350)),
    oxygen_sat = anomalyControl(1, 0.01, valid.range = c(0, 150))),
    apply = TRUE, interpolate = TRUE, verbose = "quiet")
  tag <- out$curated_data[[1L]]
  oxygen[c(3, 7)] <- NA_real_; sat[3] <- NA_real_
  expect_equal(tag$oxygen, oxygen)
  expect_equal(tag$oxygen_sat, sat)
  expect_equal(out$issues$n_corrected, c(2L, 1L))
  expect_true(all(out$issues$severity == "warning"))
  expect_true(all(grepl("out-of-range", out$issues$message, fixed = TRUE)))
})

test_that("glitch segments respect sparse optode observations and preserve the time grid", {
  dt <- as.POSIXct("2026-01-01", tz = "UTC") + 0:80
  oxygen <- rep(NA_real_, length(dt))
  obs <- seq(1L, 81L, by = 10L)
  oxygen[obs] <- c(200, 500, 205, -5, 210, 500, 215, 220, 225)
  d <- data.frame(ID = "OX_GLITCH", datetime = dt, oxygen = oxygen, depth = rep(12, length(dt)))
  ctrl <- list(oxygen = anomalyControl(1, 0.01, valid.range = c(0, 350), glitch.gap = 25))
  res <- checkSensorQuality(d, sensors = ctrl, apply = TRUE, interpolate = TRUE, verbose = "quiet")
  got <- res$curated_data[[1L]]
  expected <- oxygen; expected[obs[2:6]] <- NA_real_
  expect_equal(got$oxygen, expected)
  expect_equal(got$depth, d$depth)
  expect_equal(got$datetime, dt)
  expect_equal(res$issues$n_corrected, 5L)
  expect_equal(res$glitch_segments$n_masked, 5L)
  expect_equal(res$glitch_segments$start, dt[obs[2]])
  expect_equal(res$glitch_segments$end, dt[obs[6]])
})
