# Short, synthetic CSV based on SPL_MINI_28, with the original header and sampling pattern.
.ts_fixture <- function(root = tempfile(), id = "TS_FIXTURE", subdirectory = "TS01") {
  dir <- file.path(root, id)
  sensor_dir <- file.path(dir, subdirectory)
  dir.create(sensor_dir, recursive = TRUE, showWarnings = FALSE)
  path <- file.path(sensor_dir, "logger.CSV")
  header <- paste0("Tag ID,Date,Time,X,Y,Z,Temp. (\u00b0C),Press. (mBar),MagX,MagY,MagZ,",
                   "ADC (raw),Batt. V. (V),Metadata")
  dates <- c(rep("07/10/2026", 100L), rep("08/10/2026", 2L))
  times <- c(sprintf("23:59:59.%03d", seq(0L, 990L, 10L)), "00:00:00.000", "00:00:00.000")
  temp <- pressure <- magx <- magy <- magz <- rep("", length(dates))
  temp[c(1L, 101L)] <- c("29.90", "27.30")
  pressure[c(1L, 101L)] <- c("0.00", "100.00")
  magx[c(1L, 51L, 101L, 102L)] <- "457.5"
  magy[c(1L, 51L, 101L, 102L)] <- "-588.0"
  magz[c(1L, 51L, 101L, 102L)] <- "115.5"
  message <- rep("", length(dates))
  message[c(1L, 102L)] <- c('"Switching to 100Hz, 4g 12bit"', "Power off.")
  rows <- paste("TAG_TEST", dates, times, "0.07813", "0.32813", "0.32813",
                temp, pressure, magx, magy, magz, "", "", message, sep = ",")
  .write_crlf(enc2utf8(c(header, rows)), path)
  list(folder = dir, path = path, header = header, rows = rows)
}

.ts_md <- function(id = "TS_FIXTURE", tag = "TechnoSmart") {
  start <- as.POSIXct("2026-10-07 23:59:59", tz = "UTC")
  data.frame(id = id, tag = tag, type = "MS", deploy_date = start, data_start = start,
             lon = -91, lat = -0.8, stringsAsFactors = FALSE)
}

.ts_cols <- function(...) {
  metadataColumns(id = "id", tag_model = "tag", tag_type = "type", deploy_datetime = "deploy_date",
                  deploy_lon = "lon", deploy_lat = "lat", data_start = "data_start", ...)
}

test_that("TechnoSmart CSV imports canonical sensors, sparse readings and logger provenance", {
  f <- .ts_fixture()
  tags <- importTagData(f$folder, format = "technosmart", timezone = "-06:00", metadata = .ts_md(),
                        columns = .ts_cols(), verbose = "quiet")
  tag <- tags$TS_FIXTURE
  expect_s3_class(tag, "nautilus_tag")
  expect_identical(names(tag), c("ID", "datetime", "ax", "ay", "az", "mx", "my", "mz", "depth", "temp"))
  expect_identical(unique(tag$ID), "TS_FIXTURE")
  expect_s3_class(tag$datetime, "POSIXct")
  expect_length(tag$datetime, 101L)
  expect_equal(tag$datetime[c(1L, 101L)], as.POSIXct(c("2026-10-08 05:59:59", "2026-10-08 06:00:00"), tz = "UTC"))
  expect_lt(max(abs(diff(as.numeric(tag$datetime)) - 0.01)), 1e-6)
  expect_true(all(vapply(as.list(tag)[-(1:2)], is.double, logical(1))))
  expect_equal(tag$ax[1], 0.07813)
  expect_equal(tag$ay[1], 0.32813)
  expect_equal(tag$az[1], 0.32813)
  expect_identical(which(!is.na(tag$depth)), c(1L, 101L))
  expect_equal(tag$depth[c(1L, 101L)], c(0, 0.9945))
  expect_equal(tag$temp[c(1L, 2L, 101L)], c(29.9, NA, 27.3))
  expect_identical(which(!is.na(tag$mx)), c(1L, 51L, 101L))
  expect_equal(c(tag$mx[1L], tag$my[1L], tag$mz[1L]), c(45.75, -58.8, 11.55))

  meta <- getTagMetadata(tag)
  expect_identical(meta$sensors$clock$source_timezone, "-06:00")
  expect_identical(meta$sensors$timezone, "UTC")
  expect_equal(meta$sensors$recording_utc_offset, -6)
  export <- meta$processing[[1L]]$export
  expect_identical(export$tag_id, "TAG_TEST")
  expect_equal(export$duplicates_removed, 1)
  expect_identical(export$events$message, c("Switching to 100Hz, 4g 12bit", "Power off."))
  expect_identical(export$events$date, c("07/10/2026", "08/10/2026"))
  expect_identical(export$events$time, c("23:59:59.000", "00:00:00.000"))
  expect_identical(export$source_units$unit[match(c("depth", "mx"), export$source_units$sensor)], c("mbar", "mG"))
})

test_that("auto imports TechnoSmart alongside the example Little Leonardo file layout", {
  root <- tempfile()
  f <- .ts_fixture(root)
  ll <- file.path(root, "LL_FIXTURE")
  dir.create(file.path(ll, "LL"), recursive = TRUE)
  # SPZ_JUV_32 header blocks and representative readings, including the video flag.
  .write_crlf(c("ACCELERATION DATA ", "", " 10 msec/point", "RECORD TIME   2h 44m",
                "START DATE   0000/00/00", "START TIME    00:00:00", "", " X  ,Y   ,Z   ",
                rep(" .59,-.36, .96,", 200L)), file.path(ll, "LL", "sample_A.txt"))
  .write_crlf(c("Depth, Temp, and Video Data ", "", "RECORD TIME   2 hours 44 minutes",
                "START DATE   0000/00/00", "START TIME    00:00:00", "", "Depth , Temp,  Video ",
                "0.4  ,35.9  ,0", "0.5  ,36.0  ,1"), file.path(ll, "LL", "sample_DT.txt"))
  md <- rbind(.ts_md(), .ts_md("LL_FIXTURE", "Little Leonardo"))
  tags <- importTagData(c(f$folder, ll), sensor.subdirectory = "LL", format = "auto", metadata = md,
                        columns = .ts_cols(), verbose = "quiet")
  expect_setequal(names(tags), md$id)
  expect_s3_class(tags$TS_FIXTURE, "nautilus_tag")
  expect_s3_class(tags$LL_FIXTURE, "nautilus_tag")
  expect_equal(nrow(tags$LL_FIXTURE), 200L)
  expect_equal(tags$LL_FIXTURE$ax[1L], 0.59)
  expect_equal(tags$LL_FIXTURE$depth[c(1L, 101L)], c(0.4, 0.5))
  expect_equal(tags$LL_FIXTURE$temp[c(1L, 101L)], c(35.9, 36))
  expect_equal(as.numeric(tags$LL_FIXTURE$datetime[101L] - md$data_start[2L], units = "secs"), 1)
  expect_true(getTagMetadata(tags$LL_FIXTURE)$sensors$clock$generated)
  expect_identical(getTagMetadata(tags$LL_FIXTURE)$ancillary$video$data$video, c(FALSE, TRUE))
})

test_that("TechnoSmart honours per-deployment format, unit mappings and clock corrections", {
  f <- .ts_fixture(subdirectory = ".")
  md <- transform(.ts_md(), fmt = "technosmart")
  mapping <- data.frame(colname = "MagX", sensor = "mx", units = "uT")
  tag <- importTagData(f$folder, metadata = md, columns = .ts_cols(tag_format = "fmt"),
                       import.mapping = mapping, verbose = "quiet",
                       clock.corrections = data.frame(ID = md$id, clock_correction_s = 2))$TS_FIXTURE
  expect_equal(tag$mx[1L], 457.5)
  expect_equal(tag$my[1L], -58.8)
  expect_equal(tag$datetime[1L], md$data_start + 2)
  expect_identical(getTagMetadata(tag)$processing[[1L]]$export$events$time[1L], "23:59:59.000")
})

test_that("TechnoSmart detection handles a BOM and an extra column known to another reader", {
  f <- .ts_fixture(subdirectory = "CMD")
  .write_crlf(enc2utf8(c("\ufeffTag ID,Date,Time,X,Depth (m)", "TAG,07/10/2026,21:41:54.000,0.2,0.1")), f$path)
  expect_false(nautilus:::.catsConfirm(f$folder, "CMD"))
  expect_warning(tags <- importTagData(f$folder, format = "auto", metadata = .ts_md(),
                                      columns = .ts_cols(), verbose = "quiet"), "Depth")
  expect_equal(tags$TS_FIXTURE$ax, 0.2)
})

test_that("TechnoSmart keeps gaps and handles missing, unknown and malformed input", {
  f <- .ts_fixture()
  read_ts <- function(...) nautilus:::read_technosmart(f$folder, "TS01", ...)
  header <- "Tag ID,Date,Time,X,MagX,Other"
  rows <- c("TAG,07/10/2026,21:41:54.000,0.2,,ignored", "TAG,07/10/2026,21:41:54.020,-,NULL,ignored")
  .write_crlf(c(header, rows), f$path)
  r <- read_ts()
  expect_equal(r$data$ax, c(0.2, NA))
  expect_lt(abs(diff(as.numeric(r$data$datetime)) - 0.02), 1e-6)
  expect_false("mx" %in% names(r$data))
  expect_match(r$unread_columns, "Other")
  expect_match(read_ts(required.sensors = "mx")$reason, "missing required columns: mx")
  expect_match(read_ts(exclude.channels = "ax")$reason, "no usable sensor")

  .write_crlf(c(header, sub("07/10/2026", "31/02/2026", rows[1L]), rows[2L]), f$path)
  expect_match(read_ts()$reason, "invalid timestamps")
  .write_crlf(c(header, sub("0.2", "bad", rows[1L], fixed = TRUE), rows[2L]), f$path)
  expect_match(read_ts()$reason, "could not read|invalid numeric")
  .write_crlf(c(header, rows[1L], "short,row", rows[2L]), f$path)
  expect_match(read_ts()$reason, "could not read")
  .write_crlf(c("Date,Time,X", "07/10/2026,21:41:54.000,0.2"), f$path)
  expect_false(nautilus:::.technoSmartConfirm(f$folder, "TS01"))
  expect_match(read_ts()$reason, "recognised TechnoSmart header")

  .write_crlf(c(header, rows), f$path)
  file.copy(f$path, file.path(dirname(f$path), "another.csv"))
  expect_match(read_ts()$reason, "multiple TechnoSmart CSV files")
})

test_that("TechnoSmart uses the shared ambiguous-clock policy", {
  f <- .ts_fixture()
  .write_crlf(c("Tag ID,Date,Time,X", "TAG,25/10/2026,01:30:00.125,1"), f$path)
  read_ts <- function(...) nautilus:::read_technosmart(f$folder, "TS01", timezone = "Europe/Lisbon", ...)
  expect_match(read_ts()$reason, "nonexistent or ambiguous")
  early <- read_ts(ambiguous = "earliest")$data$datetime
  late <- read_ts(ambiguous = "latest")$data$datetime
  expect_equal(as.numeric(late) - as.numeric(early), 3600)
  expect_equal(as.numeric(late) %% 1, 0.125)
})
