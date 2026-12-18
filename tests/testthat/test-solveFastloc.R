.flNav <- function(path, time, unhealthy = integer()) {
  epoch <- as.numeric(as.POSIXct("1980-01-06", tz = "UTC"))
  gps <- nautilus:::.fastlocGpsTime(time)
  week <- floor((gps - epoch) / 604800)
  toe <- (gps - epoch) %% 604800
  tag <- function(text, label) sprintf("%-60s%s", text, label)
  header <- c(tag(sprintf("%9.2f           N: GNSS NAV DATA    G: GPS", 3.05), "RINEX VERSION / TYPE"),
              tag("", "END OF HEADER"))
  number <- function(values) paste(chartr("E", "D", sprintf("%19.12E", values)), collapse = "")
  stamp <- format(.POSIXct(gps, "UTC"), "%Y %m %d %H %M %S", tz = "UTC")
  records <- lapply(1:30, function(prn) {
    plane <- (prn - 1L) %/% 5L
    phase <- (prn - 1L) %% 5L
    orbit <- rbind(c(23, 0, 0, phase * 2 * pi / 5 + plane / 3), c(0, 0, 0, 5153.6),
                   c(toe, 0, plane * pi / 3, 0), c(55 * pi / 180, 0, 0, -8e-9),
                   c(0, 0, week, 0), c(2, as.integer(prn %in% unhealthy), 0, 23),
                   c(toe - 3600, 4, 0, 0))
    c(paste0(sprintf("G%02d %s", prn, stamp), number(c(0, 0, 0))),
      paste0("    ", apply(orbit, 1L, number)))
  })
  con <- if (endsWith(path, ".gz")) gzfile(path, "wt") else file(path, "wt")
  on.exit(close(con))
  writeLines(c(header, unlist(records)), con)
  invisible(path)
}

.flSetup <- function(root, n = 2L) {
  dir.create(root)
  time <- as.POSIXct("2024-01-01 12:00:00", tz = "UTC")
  path <- .flNav(file.path(root, "gps.rnx"), time)
  nav <- nautilus:::.fastlocReadNav(path)
  rec <- nautilus:::.fastlocReceiver(nautilus:::.fastlocFrame(c(-26.93, 38.03), 0), c(0, 0))
  capture <- time + seq_len(n) * 120
  fixes <- lapply(capture, function(t) {
    range <- nautilus:::.fastlocRange(nav, nautilus:::.fastlocGpsTime(t + 6), rec)
    vis <- which(range$visible)
    vis <- head(vis, 10L)
    period <- 299792.458
    phase <- (-(range$range[vis] + 12345) / period) %% 1
    data.frame(prn = nav$prn[vis], range = round(phase * 32736) %% 32736)
  })
  meta <- nautilus:::.newNautilusMeta()
  meta$id <- "TRACK_A"
  meta$deployment$datetime <- time
  meta$deployment$recovery_datetime <- time + 1000
  meta$deployment$lon <- -27
  meta$deployment$lat <- 38
  meta$ancillary$source_device <- list(make = "Wildlife Computers", ptt = "61700")
  meta$ancillary$wc_import <- list(folder = root, run = "track_a-1", n_snapshot_rows = n)
  tag <- nautilus:::new_nautilus_tag(data.table::data.table(ID = "TRACK_A", datetime = time + 0:4, depth = 1:5), meta)
  list(root = root, time = time, capture = capture, nav = path, fixes = fixes, tag = tag, truth = rec)
}

.flCsv <- function(f, solved = integer(), invalid_bits = integer(), path = file.path(f$root, "TRACK_A-1-FastGPS.csv")) {
  n <- length(f$capture)
  d <- data.frame(Name = "61700", Day = format(f$capture, "%d-%b-%Y", tz = "UTC"),
                  Time = format(f$capture, "%H:%M:%S", tz = "UTC"), Count = seq_len(n),
                  Latitude = NA_real_, Longitude = NA_real_, check.names = FALSE)
  d[["Time Offset"]] <- NA_real_
  d[["Time Error"]] <- NA_real_
  d[["Range Bits"]] <- 15L
  d[["Range Bits"]][invalid_bits] <- 13L
  d[solved, c("Latitude", "Longitude", "Time Error")] <- list(f$truth$lat, f$truth$lon, 6)
  for (j in seq_len(max(lengths(lapply(f$fixes, `[[`, "prn"))))) {
    fields <- data.frame(Id = vapply(f$fixes, function(x) as.numeric(x$prn[j]), numeric(1L)),
                         Range = vapply(f$fixes, function(x) x$range[j], numeric(1L)),
                         Signal = 20, Doppler = 1.2, CNR = 30)
    d <- cbind(d, fields)
  }
  data.table::fwrite(d, path)
  path
}

.flTag <- function(f, path) {
  parsed <- nautilus:::.wcReadFixFile(path, fast = TRUE)
  meta <- getTagMetadata(f$tag)
  meta$ancillary$fastloc <- parsed$raw[c("snapshots", "measurements")]
  meta$ancillary$wc_import$snapshot_file <- path
  if (nrow(parsed$positions)) meta$ancillary$positions <- list(data = as.data.frame(parsed$positions))
  nautilus:::.restoreMeta(data.table::copy(f$tag), meta)
}

test_that("GPS leap offsets, RINEX records and orbit propagation follow LNAV conventions", {
  times <- as.POSIXct(c("2016-12-31 23:59:59", "2017-01-01 00:00:00", "2024-01-07 00:00:00"), tz = "UTC")
  expect_equal(nautilus:::.fastlocGpsTime(times) - as.numeric(times), c(17, 18, 18))
  expect_equal(nautilus:::.fastlocUtcTime(nautilus:::.fastlocGpsTime(times[2L])), times[2L])
  expect_true(is.na(nautilus:::.fastlocUtcTime(nautilus:::.fastlocGpsTime(times[2L]) - 1)))
  file <- tempfile(fileext = ".rnx.gz")
  .flNav(file, times[3L], unhealthy = 2L)
  nav <- nautilus:::.fastlocReadNav(file)
  expect_equal(nrow(nav), 30L)
  expect_equal(nav$toe_s[1L], 18)
  gps <- nautilus:::.fastlocGpsTime(times[3L])
  sat <- nautilus:::.fastlocSatellite(nav[1L, ], gps)
  # For the circular reference orbit at M = 0 the radius is a and z is zero.
  angle <- -7.2921151467e-5 * 18
  expect_equal(c(sat$xyz), 5153.6^2 * c(cos(angle), sin(angle), 0), tolerance = 1e-10)
  expect_equal(nautilus:::.fastlocSelectNav(nav, 1:3, gps, 30)$prn, c(1L, 3L))
  expect_null(nautilus:::.fastlocSelectNav(nav, 1:3, gps + 7201, 0))
})

test_that("solving fills a mixed dataset and keeps full tags and snapshot diagnostics", {
  f <- .flSetup(tempfile())
  tag <- .flTag(f, .flCsv(f, solved = 1L))
  meta <- getTagMetadata(tag)
  meta$ancillary$positions$data$residual <- 27
  argos <- data.frame(datetime = f$time + 50, type = "Argos", lon = -28, lat = 38,
                      quality = "2", timing_eligible = TRUE)
  meta$ancillary$positions$data <- as.data.frame(data.table::rbindlist(list(meta$ancillary$positions$data, argos), fill = TRUE))
  tag <- nautilus:::.restoreMeta(tag, meta)
  results <- solveFastloc(tag, ephemeris = f$nav, verbose = 0)
  expect_named(results, "TRACK_A")
  x <- results[[1L]]
  expect_s3_class(x, "nautilus_tag")
  expect_equal(x$depth, tag$depth)
  output <- getTagMetadata(x)
  p <- output$ancillary$positions$data
  expect_equal(p$type, c("Argos", "FastGPS", "FastGPS"))
  expect_equal(p$residual, c(NA_real_, 27, NA_real_))
  expect_equal(p$timing_eligible, c(TRUE, TRUE, FALSE))
  expect_lt(abs(p$lon[3L] - f$truth$lon), 0.001)
  expect_lt(abs(p$lat[3L] - f$truth$lat), 0.001)
  expect_lt(abs(p$time_error_s[3L] - 6), 0.5)
  expect_equal(output$ancillary$fastloc$diagnostics$status, c("already_solved", "solved"))
  expect_equal(tail(output$processing, 1L)[[1L]]$pending, 0L)
  expect_equal(output$ancillary$fastloc$ephemeris$source, "local")
  expect_null(getTagMetadata(tag)$ancillary$fastloc$diagnostics)

  # A solved tag can be reopened in a session without navigation files.
  file <- file.path(f$root, "TRACK_A.rds")
  saveRDS(x, file)
  testthat::local_mocked_bindings(.fastlocGetNav = function(...) stop("unexpected fetch"), .package = "nautilus")
  again <- solveFastloc(file, verbose = 0)[[1L]]
  expect_equal(getTagMetadata(again)$ancillary$positions$data, p)
  expect_equal(getTagMetadata(again)$ancillary$fastloc$diagnostics$candidates[[2L]],
               output$ancillary$fastloc$diagnostics$candidates[[2L]])
  plot_file <- tempfile(fileext = ".pdf")
  filtered <- filterLocations(x, max.residual = 35, max.residual.m = 0, plot.file = plot_file,
                              coastline = "none", verbose = 0)[[1L]]
  expect_true(file.size(plot_file) > 0)
  removed <- getTagMetadata(filtered)$ancillary$positions$rejected
  expect_equal(removed$reason, "residual_m")
  again <- solveFastloc(filtered, verbose = 0)[[1L]]
  expect_equal(nrow(getTagMetadata(again)$ancillary$positions$data), 2L)
})

test_that("cache-only solves use validated gzip files and preserve no-fix tags", {
  f <- .flSetup(tempfile(), n = 3L)
  tag <- .flTag(f, .flCsv(f, invalid_bits = 3L))
  cache <- file.path(f$root, "cache")
  dir.create(cache)
  name <- "BRDC00WRD_R_20240010000_01D_GN.rnx.gz"
  empty_cache <- file.path(f$root, "missing-cache")
  failed <- solveFastloc(tag, cache.dir = empty_cache, offline = TRUE, verbose = 0)[[1L]]
  diagnostics <- getTagMetadata(failed)$ancillary$fastloc$diagnostics
  expect_equal(diagnostics$status, c("missing_ephemeris", "missing_ephemeris", "unsupported_range_bits"))
  expect_match(diagnostics$ephemeris_issue[1L], "2024-01-01 no usable cached ephemeris")
  expect_false(dir.exists(empty_cache))
  .flNav(file.path(cache, name), f$time)
  compared <- solveFastloc(tag, cache.dir = cache, mode = "compare", verbose = 0)[[1L]]
  meta <- getTagMetadata(compared)
  expect_null(meta$ancillary$positions)
  expect_equal(nrow(meta$ancillary$fastloc$comparisons), 2L)
  expect_equal(tail(meta$processing, 1L)[[1L]]$pending, 3L)
  expect_equal(basename(meta$ancillary$fastloc$ephemeris$path), name)
  saved <- solveFastloc(tag, cache.dir = cache, offline = TRUE, return.data = FALSE,
                        output.dir = f$root, output.suffix = "-native", verbose = 0)
  expect_equal(basename(saved), "TRACK_A-native.rds")
  expect_equal(nrow(getTagMetadata(readRDS(saved))$ancillary$positions$data), 2L)
})

test_that("a nearby export cannot rescue missing snapshots and missing priors fail before fetching", {
  f <- .flSetup(tempfile())
  path <- .flCsv(f)
  testthat::local_mocked_bindings(.fastlocGetNav = function(...) stop("unexpected fetch"), .package = "nautilus")
  out <- solveFastloc(f$tag, verbose = 0)[[1L]]
  expect_null(getTagMetadata(out)$ancillary$fastloc)
  expect_false("fastgps" %in% names(formals(solveFastloc)))
  tag <- .flTag(f, path)
  meta <- getTagMetadata(tag)
  meta$deployment$lon <- NA_real_
  tag <- nautilus:::.restoreMeta(tag, meta)
  out <- solveFastloc(tag, verbose = 0)[[1L]]
  expect_equal(getTagMetadata(out)$ancillary$fastloc$diagnostics$status, rep("missing_seed", 2))
})

test_that("cold downloads are validated before publication and a warm cache avoids downloads", {
  f <- .flSetup(tempfile())
  tag <- .flTag(f, .flCsv(f))
  cache <- file.path(f$root, "cache")
  requests <- character()
  testthat::local_mocked_bindings(download.file = function(url, destfile, ...) {
    requests <<- c(requests, url)
    if (grepl("_GN\\.rnx\\.gz$", url)) writeLines("<html>not navigation</html>", destfile)
    else .flNav(destfile, f$time)
    0L
  }, .package = "utils")
  first <- solveFastloc(tag, cache.dir = cache, verbose = 0)[[1L]]
  expect_length(requests, 2L)
  expect_match(requests[2L], "BRDC00IGS_R_20240010000_01D_MN")
  expect_identical(list.files(cache), "BRDC00IGS_R_20240010000_01D_MN.rnx.gz")
  expect_equal(nrow(getTagMetadata(first)$ancillary$positions$data), 2L)
  second <- solveFastloc(tag, cache.dir = cache, verbose = 0)[[1L]]
  expect_length(requests, 2L)
  expect_equal(getTagMetadata(second)$ancillary$positions$data, getTagMetadata(first)$ancillary$positions$data)
})

test_that("arbitrary code offsets and one erroneous satellite do not become false fixes", {
  f <- .flSetup(tempfile(), n = 1L)
  altered <- f$fixes[[1L]]
  bad <- altered$prn[2L]
  altered$range <- (altered$range + 21000) %% 32736
  altered$range[2L] <- (altered$range[2L] + 800) %% 32736
  f$fixes[[1L]] <- altered
  tag <- .flTag(f, .flCsv(f))
  out <- solveFastloc(tag, ephemeris = f$nav, verbose = 0)[[1L]]
  anc <- getTagMetadata(out)$ancillary
  p <- anc$positions$data
  expect_equal(p$bad_sats, 1L)
  expect_lt(abs(p$lon - f$truth$lon), 0.001)
  expect_lt(abs(p$lat - f$truth$lat), 0.001)
  expect_false(anc$fastloc$diagnostics$satellites[[1L]]$used[altered$prn == bad])
})

test_that("range phases wrap over 32736 counts and out-of-period codes are excluded", {
  f <- .flSetup(tempfile())
  f$fixes[[1L]] <- data.frame(prn = 1:7, range = c(0, 1, 16368, 32734, 32735, 32736, 32767))
  f$fixes[[2L]] <- data.frame(prn = 1:5, range = c(10, 20, 30, 40, 32736))
  tag <- .flTag(f, .flCsv(f))
  observed <- NULL
  testthat::local_mocked_bindings(.fastlocCandidates = function(nav, phase, ...) {
    observed <<- data.frame(prn = nav$prn, phase = phase)
    list()
  }, .package = "nautilus")

  out <- solveFastloc(tag, ephemeris = f$nav, verbose = 0)[[1L]]
  raw <- getTagMetadata(out)$ancillary$fastloc
  step_m <- 299792.458 / 32736
  expect_equal(observed$prn, 1:5)
  expect_equal(observed$phase, c(0, 299792.458 - step_m, 299792.458 / 2, 2 * step_m, step_m),
               tolerance = 1e-8)
  expect_equal(raw$diagnostics$status, c("no_acceptable_fit", "too_few_satellites"))
  expect_equal(raw$measurements, getTagMetadata(tag)$ancillary$fastloc$measurements)
})

test_that("stationary Fastloc captures recover the known position with the corrected range scale", {
  # Thirteen stationary captures on 2026-12-18, with the original code counts
  # and clock offset retained under a synthetic tag ID. The navigation fixture
  # contains the eight selected GPS records from BKG's daily RINEX file:
  # BRDC00WRD_S_20263520000_01D_MN.rnx.gz (MD5 28e6e8a501a1dbcb4c483a5d151d30a7).
  csv <- testthat::test_path("fixtures", "fastloc-stationary-FastGPS.csv")
  nav <- testthat::test_path("fixtures", "fastloc-stationary-nav.rnx")
  meta <- nautilus:::.newNautilusMeta()
  meta$id <- "STATIONARY"
  meta$deployment$datetime <- as.POSIXct("2026-12-18 11:37:00", tz = "UTC")
  meta$deployment$recovery_datetime <- as.POSIXct("2026-12-18 12:47:00", tz = "UTC")
  # Use the coarse position supplied to the original benchmark, independently
  # of the surveyed reference position (-28.62711, 38.54169).
  meta$deployment$lon <- -28.625
  meta$deployment$lat <- 38.54167
  tag <- nautilus:::new_nautilus_tag(data.table::data.table(
    ID = "STATIONARY", datetime = meta$deployment$datetime + 0:4, depth = 1:5), meta)
  tag <- .flTag(list(tag = tag), csv)

  out <- solveFastloc(tag, ephemeris = nav, height.m = 20, verbose = 0)[[1L]]
  anc <- getTagMetadata(out)$ancillary
  p <- anc$positions$data
  expect_equal(anc$fastloc$diagnostics$status, c(rep("too_few_satellites", 2L), rep("solved", 11L)))
  expect_equal(p$snapshot_id, 3:13)
  expect_equal(p$satellites_used, c(5L, 7L, 7L, rep(6L, 8L)))
  expect_true(all(p$bad_sats == 0L))
  expect_true(all(!p$timing_eligible))

  error_m <- 1000 * nautilus:::.trackDistance(p$lon, p$lat, -28.62711, 38.54169)
  expect_lt(median(error_m), 55)
  expect_lt(sqrt(mean(error_m^2)), 110)
  expect_lt(max(error_m), 240)
  expect_true(all(p$residual_rms_m < 25))
  # The original 11:55:44 and 11:59:44 six-satellite fixes were hundreds of
  # metres away; the intervening 11:57:44 capture was ambiguous.
  last <- match(11:13, p$snapshot_id)
  expect_true(all(error_m[last] < 65))
  expect_true(all(p$residual_rms_m[last] < 15))
  expect_true(all(abs(p$time_error_s[last] + 0.74) < 0.10))
})

test_that("corrected ranges resolve a large negative clock offset without a time anchor", {
  f <- .flSetup(tempfile(), n = 1L)
  # Synthetic analogue of the approximately 42-second offset on PIN_18.
  # The phases were generated six seconds after the original capture time.
  f$capture <- f$capture + 48
  tag <- .flTag(f, .flCsv(f))
  out <- solveFastloc(tag, ephemeris = f$nav, clock.window.s = 60, verbose = 0)[[1L]]
  p <- getTagMetadata(out)$ancillary$positions$data
  expect_equal(p$snapshot_id, 1L)
  expect_lt(1000 * nautilus:::.trackDistance(p$lon, p$lat, f$truth$lon, f$truth$lat), 100)
  expect_lt(abs(p$time_error_s + 42), 0.5)
  expect_lt(p$residual_rms_m, 10)
  expect_false(p$timing_eligible)
})

test_that("near-tied distinct positions stay ambiguous", {
  f <- .flSetup(tempfile(), n = 1L)
  tag <- .flTag(f, .flCsv(f))
  testthat::local_mocked_bindings(.fastlocCandidates = function(...) {
    list(list(east = 2000, north = 100, clock = 0, score = 10),
         list(east = -500, north = 100, clock = 3, score = 12))
  }, .package = "nautilus")
  out <- solveFastloc(tag, ephemeris = f$nav, verbose = 0)[[1L]]
  anc <- getTagMetadata(out)$ancillary
  expect_null(anc$positions)
  expect_equal(anc$fastloc$diagnostics$status, "ambiguous")
  expect_equal(nrow(anc$fastloc$diagnostics$candidates[[1L]]), 2L)
})

test_that("raw-only snapshots can be solved from a saved import after deleting the export", {
  root <- tempfile()
  dep <- file.path(root, "TRACK_A")
  dir.create(file.path(dep, "CMD"), recursive = TRUE)
  f <- .flSetup(file.path(dep, "WC"))
  csv <- .flCsv(f, path = file.path(f$root, "out-FastGPS.csv"))
  data.table::fwrite(data.frame(dt = format(f$time + 0:29, "%Y-%m-%d %H:%M:%S", tz = "UTC"), depth = 1:30),
                     file.path(dep, "CMD", "sensor.csv"))
  metadata <- data.frame(ID = "TRACK_A", tag = "TestTag", type = "MS", tagging_date = f$time,
                         deploy_lon = -27, deploy_lat = 38, argos_ptt = "61700")
  expect_warning(tags <- importTagData(dep, metadata = metadata, verbose = 0, alignment = alignmentControl(method = "none"),
                        import.mapping = data.frame(colname = c("dt", "depth"), sensor = c("datetime", "depth"),
                                                    units = c("UTC", "m"))), "zero usable solved Fastloc fixes")
  ancillary <- getTagMetadata(tags[[1L]])$ancillary
  expect_null(ancillary$positions)
  expect_equal(ancillary$wc_import$run, "out")
  expect_equal(ancillary$wc_import$snapshot_file, csv)
  expect_equal(ancillary$wc_import$snapshot_md5, unname(tools::md5sum(csv)))
  expect_equal(nrow(ancillary$fastloc$snapshots), 2L)
  expect_equal(ancillary$fastloc$measurements$cnr, rep(30, sum(vapply(f$fixes, nrow, integer(1L)))))
  saved <- file.path(root, "TRACK_A.rds")
  saveRDS(tags[[1L]], saved)
  unlink(csv)
  expect_false(file.exists(csv))
  result <- solveFastloc(saved, ephemeris = f$nav, verbose = 0)
  solved <- getTagMetadata(result[[1L]])$ancillary
  expect_equal(solved$positions$data$snapshot_id, ancillary$fastloc$snapshots$snapshot_id)
  expect_equal(solved$positions$data$lon, rep(f$truth$lon, 2L), tolerance = 0.0001)
  expect_equal(solved$fastloc$measurements, ancillary$fastloc$measurements)
  expect_null(getTagMetadata(readRDS(saved))$ancillary$positions)
})
