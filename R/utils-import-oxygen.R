#' Oxygen channels and their display labels
#' @keywords internal
#' @noRd
.oxygenChannels <- function() c("oxygen", "oxygen_sat")

.oxygenLabels <- function() {
  c(oxygen = "Dissolved oxygen (\u00b5mol/L)", oxygen_sat = "Oxygen saturation (% air sat.)")
}

.oxygenDiagnostics <- function(header) {
  keys <- c(status = "Oxygen status", phase = "Oxygen (dphi - m\u00ba)",
            signal_mv = "Oxygen signal intensity (mV)", ambient_mv = "Oxygen ambient light (mV)")
  cols <- stats::setNames(header[match(.normalizeHeader(keys), .normalizeHeader(header))], names(keys))
  cols[!is.na(cols)]
}

#' Identify the layout in which a failed optode can omit four fields mid-record
#' @keywords internal
#' @noRd
.isCEiiALiteOxygen <- function(header) {
  expected <- c("Date", "Bat (V)", "Bat (%)", "Ax (g)", "Ay (g)", "Az (g)",
                "Gx (\u00b0/s)", "Gy (\u00b0/s)", "Gz (\u00b0/s)", "Mx (\u00b5T)", "My (\u00b5T)", "Mz (\u00b5T)",
                "Velocity (ticks/s)", "Oxygen (umol/L)", "Oxygen (% air sat.)",
                "Oxygen (dphi - m\u00ba)", "Oxygen status", "Oxygen signal intensity (mV)",
                "Oxygen ambient light (mV)", "Pressure (bar)", "Temperature (\u00baC)", "Depth (m)")
  identical(.normalizeHeader(header), .normalizeHeader(expected))
}

#' Normalise the compact CEiiA device clock before standard calendar and zone checks
#' @keywords internal
#' @noRd
.normalizeCEiiAClock <- function(x) {
  x <- trimws(x)
  compact <- grepl("^[0-9]{2}/[0-9]{1,2}/[0-9]{1,2} [0-9]{2}:[0-9]{2}:[0-9]{2}:[0-9]{3}$", x)
  if (!any(compact)) return(x)
  date <- sub(" .*", "", x[compact])
  days <- unique(date)
  fields <- matrix(as.integer(unlist(strsplit(days, "/", fixed = TRUE))), ncol = 3L, byrow = TRUE)
  iso <- sprintf("20%02d-%02d-%02d", fields[, 1L], fields[, 2L], fields[, 3L])
  time <- sub("^[^ ]+ ", "", x[compact])
  x[compact] <- paste(iso[match(date, days)], sub(":([0-9]{3})$", ".\\1", time))
  x
}

#' Repair isolated missing second carries, with both neighbouring samples as evidence
#' @keywords internal
#' @noRd
.repairCEiiACarries <- function(time) {
  epoch <- as.numeric(time)
  backwards <- which(diff(epoch) < 0) + 1L
  i <- backwards[backwards < length(epoch)]
  # A :000 reading was emitted with the previous second. Adding exactly one second must put
  # it between two normal 20 Hz intervals. Keep less determinate clock jumps for review.
  before <- epoch[i] + 1 - epoch[i - 1L]
  after <- epoch[i + 1L] - epoch[i] - 1
  repair <- i[epoch[i] == floor(epoch[i]) & before >= 0.02 & before <= 0.08 &
                after >= 0.02 & after <= 0.08 & floor(epoch[i - 1L]) == epoch[i]]
  time[repair] <- time[repair] + 1
  list(datetime = time, repaired = repair, other = length(backwards) - length(repair))
}

#' Disambiguate short LITE rows in a bounded-memory pass before selecting columns
#' @keywords internal
#' @noRd
.prepareCEiiAOxygenCSV <- function(path, output) {
  src <- file(path, "rb")
  on.exit(close(src), add = TRUE)
  dst <- file(output, "wb")
  on.exit(close(dst), add = TRUE)
  writeLines(readLines(src, n = 1L, warn = FALSE), dst, useBytes = TRUE)
  offset <- 1L
  n_repaired <- 0L
  repeat {
    lines <- readLines(src, n = 100000L, warn = FALSE)
    if (!length(lines)) break
    short <- which(nzchar(lines) & !grepl("^(?:[^,]*,){21}[^,]*$", lines, perl = TRUE, useBytes = TRUE))
    for (i in short) {
      # The extra character preserves the last field when the row ends in a delimiter.
      fields <- strsplit(paste0(lines[i], "~"), ",", fixed = TRUE)[[1L]]
      n <- length(fields)
      fields[n] <- sub("~$", "", fields[n])
      if (n == 18L && identical(fields[14:15], c("NaN", "NaN")) && all(nzchar(fields[16:18]))) {
        # Firmware omits phase, status, signal and ambient fields on a peripheral failure.
        fields <- c(fields[1:15], rep("", 4L), fields[16:18])
      } else if ((n == 19L && all(!nzchar(fields[14:19]))) ||
                 (n == 15L && identical(fields[14:15], c("NaN", "NaN")))) {
        fields <- c(fields, rep("", 22L - n))
      } else {
        stop(sprintf("unrecognised CEiiA row layout on line %d (%d fields)", offset + i, n), call. = FALSE)
      }
      lines[i] <- paste(fields, collapse = ",")
    }
    writeLines(lines, dst, useBytes = TRUE)
    offset <- offset + length(lines)
    n_repaired <- n_repaired + length(short)
  }
  n_repaired
}

#' Read selected sensor and optode diagnostic columns from a logger CSV
#' @keywords internal
#' @noRd
.readMappedSensorCSV <- function(path, selected, classes, lite, oxygen) {
  repaired <- 0L
  if (lite) {
    tmp <- tempfile(fileext = ".csv")
    on.exit(unlink(tmp), add = TRUE)
    repaired <- .prepareCEiiAOxygenCSV(path, tmp)
    path <- tmp
  }
  read_warning <- NULL
  data <- withCallingHandlers(
    data.table::fread(file = path, select = selected, colClasses = classes, showProgress = FALSE,
                      na.strings = c("NA", "", "NULL", "NaN", "-")),
    warning = function(w) {
      if (is.null(read_warning)) read_warning <<- conditionMessage(w)
      invokeRestart("muffleWarning")
    })
  if (oxygen && !is.null(read_warning)) stop(read_warning, call. = FALSE)
  list(data = data, repaired = repaired)
}

#' Retain device readings and diagnostics independently of the analysis columns
#' @keywords internal
#' @noRd
.collectOxygenSamples <- function(d, mapping, diagnostics, raw_clock, path, lite) {
  channels <- intersect(.oxygenChannels(), names(d))
  sources <- c(channels, unname(diagnostics))
  for (name in sources) {
    if (!is.numeric(d[[name]])) stop(paste("non-numeric oxygen field:", name), call. = FALSE)
  }
  rows <- which(Reduce(`|`, lapply(sources, function(name) !is.na(d[[name]]))))
  if (!length(rows)) return(NULL)
  samples <- data.table::data.table(datetime = d$datetime[rows], clock_text = raw_clock[rows],
                                    source_file = basename(path), source_row = rows + 1L)
  for (name in names(diagnostics)) data.table::set(samples, j = name, value = d[[diagnostics[[name]]]][rows])
  status <- samples$status
  known_code <- if (is.null(status)) rep(FALSE, length(rows)) else
    is.finite(status) & status >= 0 & status <= .Machine$integer.max & status == floor(status)
  # The LITE samples containing these Pico-O2 error flags also contain the failure sentinel.
  # Preserve all raw codes. In particular, warning codes (e.g. low signal) remain reviewable.
  status_error <- rep(FALSE, length(rows))
  if (lite && any(known_code))
    status_error[known_code] <- bitwAnd(as.integer(status[known_code]), 4L + 16L) != 0L
  bad <- status_error
  for (channel in channels) {
    raw <- d[[channel]][rows]
    unit <- as.character(mapping$original_units_map[match(channel, mapping$sensor_name_out)])
    data.table::set(samples, j = paste0(channel, "_raw"), value = raw)
    data.table::set(samples, j = paste0(channel, "_source_unit"), value = rep(unit, length(rows)))
    invalid <- is.infinite(raw) | (!is.na(raw) & raw < 0)
    bad <- bad | invalid
    if (channel == "oxygen") raw <- .convertUnits(raw, unit)
    raw[invalid | status_error] <- NA_real_
    data.table::set(d, i = rows, j = channel, value = as.numeric(raw))
  }
  flagged <- if (is.null(status)) rep(FALSE, length(rows)) else !is.na(status) & (!known_code | status != 0)
  samples[, quality := ifelse(bad, "invalid", ifelse(flagged, "flagged", ifelse(known_code, "ok", "unreported")))]
  list(rows = rows, data = samples)
}

#' Read the metadata CSV emitted beside a CEiiA export
#' @keywords internal
#' @noRd
.readCEiiAResume <- function(path) {
  r <- tryCatch({
    text <- paste(c(readLines(path, n = 2L, warn = FALSE), ""), collapse = "\n")
    utils::read.csv(text = text, nrows = 1L, fill = TRUE, check.names = FALSE, colClasses = "character")
  }, error = function(e) NULL)
  if (is.null(r) || !all(c("utc", "sampleRate", "sensorStatus") %in% names(r))) return(NULL)
  row <- if (nrow(r)) as.list(r[1L, , drop = FALSE]) else list()
  keys <- c("utc", "sampleRate", "sensorStatus", "beginDate", "endDate", "duration", "endStatus")
  list(source = path, source_type = "ceiia_resume_csv", device = list(), logging = NULL,
       sample_rate = if (length(row)) suppressWarnings(as.numeric(row$sampleRate)) else NA_real_,
       calibration = NULL, export = row[intersect(keys, names(row))])
}
