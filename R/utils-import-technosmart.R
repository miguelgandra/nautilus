#' Built-in mapping for the TechnoSmart archival CSV export
#' @keywords internal
#' @noRd
.technoSmartMappings <- function() {
  data.frame(
    colname = c("Date", "Time", "X", "Y", "Z", "Temp. (\u00b0C)", "Press. (mBar)",
                "MagX", "MagY", "MagZ"),
    sensor = c("date", "time", "ax", "ay", "az", "temp", "depth", "mx", "my", "mz"),
    units = c("", "", "g", "g", "g", "C", "mbar", "mG", "mG", "mG"),
    stringsAsFactors = FALSE)
}

#' Match the TechnoSmart header and map its sensor channels
#' @keywords internal
#' @noRd
.technoSmartProbe <- function(file, mapping, mapping_norm) {
  header <- tryCatch({
    line <- readLines(file, n = 1L, warn = FALSE)
    if (!length(line)) return(NULL)
    names(data.table::fread(text = paste0(line, "\n"), nrows = 0L, sep = ",", header = TRUE))
  }, warning = function(w) NULL, error = function(e) NULL)
  norm <- .normalizeHeader(header)
  keys <- c("tag id", "date", "time")
  if (!all(keys %in% norm)) return(NULL)
  fm <- .buildFileMapping(header, mapping, mapping_norm)
  if (!any(fm$sensor_name_out %in% .sensorChannels())) return(NULL)
  list(file = file, header = header, norm = norm, mapping = fm,
       source = stats::setNames(header[match(c(keys, "metadata"), norm)],
                                c("tag_id", "date", "time", "metadata")))
}

#' Find the first location containing TechnoSmart exports
#'
#' Prefer the requested subdirectory, then the deployment root. The final tier allows a tag-specific
#' immediate subdirectory (e.g. TS01) when a fleet uses different subdirectory names.
#' @keywords internal
#' @noRd
.technoSmartDiscover <- function(folder, sensor.subdirectory, mapping = .technoSmartMappings()) {
  locations <- unique(c(sensor.subdirectory, "."))
  fallback <- setdiff(list.dirs(folder, full.names = FALSE, recursive = FALSE), locations)
  norm <- .normalizeHeader(mapping$colname)
  for (dirs in c(as.list(locations), list(fallback))) {
    files <- unlist(lapply(dirs, function(dir) .listSensorCSVs(folder, dir)), use.names = FALSE)
    probes <- lapply(files, .technoSmartProbe, mapping = mapping, mapping_norm = norm)
    hits <- Filter(Negate(is.null), probes)
    if (length(hits)) return(hits)
  }
  list()
}

.technoSmartConfirm <- function(folder, sensor.subdirectory) {
  length(.technoSmartDiscover(folder, sensor.subdirectory)) > 0L
}

.technoSmartHasData <- function(folder, sensor.subdirectory) {
  length(.listSensorCSVs(folder, ".")) > 0L ||
    length(.listSensorCSVs(folder, sensor.subdirectory)) > 0L ||
    .technoSmartConfirm(folder, sensor.subdirectory)
}

#' Read one TechnoSmart archival CSV into the canonical sensor frame
#'
#' Slow channels stay sparse on the acceleration clock. Logger events are import provenance with their
#' original clock strings, so a duplicate event row can be removed from the sensor data independently.
#' @return A primary reader result with `data` or a deployment-level failure `reason`.
#' @keywords internal
#' @noRd
read_technosmart <- function(folder, sensor.subdirectory, import.mapping = NULL,
                             required.sensors = NULL, timezone = "UTC", ambiguous = "error",
                             exclude.channels = character(0)) {
  fail <- function(reason) list(data = NULL, reason = reason)
  defaults <- .technoSmartMappings()
  custom_sources <- .normalizeHeader(import.mapping$colname)
  mapping <- rbind(import.mapping, defaults[!.normalizeHeader(defaults$colname) %in% custom_sources, ])
  hits <- .technoSmartDiscover(folder, sensor.subdirectory, mapping)
  if (!length(hits)) return(fail("no CSV with a recognised TechnoSmart header and sensor columns"))
  if (length(hits) > 1L) {
    files <- vapply(hits, function(p) p$file, character(1))
    return(fail(paste("multiple TechnoSmart CSV files found:", paste(files, collapse = ", "))))
  }
  p <- hits[[1L]]
  filename <- basename(p$file)
  fm <- p$mapping
  if (anyDuplicated(p$norm) || anyDuplicated(fm$colname_in_csv))
    return(fail(paste("duplicate column names or mappings in", filename)))

  time_columns <- fm$sensor_name_out %in% c("date", "time", "datetime")
  source_columns <- unname(p$source[!is.na(p$source)])
  selected <- unique(c(fm$colname_in_csv, source_columns))
  text_columns <- union(fm$colname_in_csv[time_columns], source_columns)
  read_warning <- NULL
  d <- tryCatch(withCallingHandlers(
    data.table::fread(file = p$file, sep = ",", header = TRUE, select = selected,
                      colClasses = list(character = text_columns, numeric = setdiff(selected, text_columns)),
                      na.strings = c("NA", "", "NULL", "NaN", "-"),
                      blank.lines.skip = TRUE, showProgress = FALSE),
    warning = function(w) {
      if (is.null(read_warning)) read_warning <<- conditionMessage(w)
      invokeRestart("muffleWarning")
    }), error = function(e) e)
  if (inherits(d, "error")) return(fail(paste0("could not read ", filename, ": ", conditionMessage(d))))
  if (!is.null(read_warning)) return(fail(paste0("could not read ", filename, ": ", read_warning)))
  if (!nrow(d)) return(fail(paste("no sensor rows in", filename)))

  tag_ids <- unique(trimws(d[[p$source[["tag_id"]]]]))
  tag_ids <- tag_ids[!is.na(tag_ids) & nzchar(tag_ids)]
  if (length(tag_ids) > 1L) return(fail(paste("multiple source Tag IDs in", filename)))
  messages <- trimws(d[[p$source[["metadata"]]]])
  event_rows <- which(!is.na(messages) & nzchar(messages))
  events <- data.frame(date = d[[p$source[["date"]]]][event_rows],
                       time = d[[p$source[["time"]]]][event_rows],
                       message = messages[event_rows], stringsAsFactors = FALSE)
  d <- d[, fm$colname_in_csv, with = FALSE]
  data.table::setnames(d, fm$sensor_name_out)
  d <- tryCatch(.addDatetime(d, fm, timezone, ambiguous), error = function(e) e)
  if (inherits(d, "error"))
    return(fail(paste0("invalid timestamps in ", filename, ": ", conditionMessage(d))))

  clock <- attr(d, "nautilus.clock", exact = TRUE)
  data.table::setattr(d, "nautilus.clock", NULL)
  clock$sources <- stats::setNames(list(clock), p$file)
  data.table::setorder(d, datetime)
  dup <- duplicated(d$datetime)
  if (any(dup)) d <- d[!dup]

  channels <- intersect(.sensorChannels(), names(d))
  excluded <- intersect(exclude.channels, channels)
  present <- setdiff(channels, excluded)
  unit_notes <- character(0)
  for (channel in present) {
    value <- d[[channel]]
    if (!is.numeric(value) || any(is.infinite(value)))
      return(fail(sprintf("invalid numeric values in %s (%s)", filename, channel)))
    if (all(is.na(value))) {
      present <- setdiff(present, channel)
    } else {
      from <- fm$original_units_map[match(channel, fm$sensor_name_out)]
      # 100 mbar per dbar. Apply the same seawater approximation used by the other unit conversions.
      converted <- if (from == "mbar") .convertUnits(value / 100, "dbar") else .convertUnits(value, from)
      data.table::set(d, j = channel, value = as.numeric(converted))
      if (from %in% c("mbar", "mG", "m/s2", "mrad/s", "deg/s")) {
        unit_notes <- c(unit_notes, sprintf("%s from %s", channel, from))
      }
    }
  }
  missing <- setdiff(required.sensors, present)
  if (length(missing)) return(fail(paste("missing required columns:", paste(missing, collapse = ", "))))
  if (!length(present)) return(fail("no usable sensor channels were read"))
  drop <- setdiff(names(d), c("datetime", present))
  if (length(drop)) data.table::set(d, j = drop, value = NULL)

  diagnostic <- .normalizeHeader(c("ADC (raw)", "Batt. V. (V)"))
  unread <- p$header[!p$header %in% selected & !p$norm %in% diagnostic]
  source_units <- data.frame(sensor = present,
                             unit = fm$original_units_map[match(present, fm$sensor_name_out)],
                             stringsAsFactors = FALSE)
  list(data = d, reason = NULL, mapping = fm, selected_cols = .toUTF8(fm$colname_in_csv),
       excluded = excluded, temp_status = attr(fm, "temp_status"), clock = clock,
       recording_utc_offset = if (!is.na(clock$source_timezone)) .tzOffsetHours(timezone, d$datetime[1L]),
       unit_notes = unit_notes,
       unread_columns = if (length(unread)) paste0(filename, ": ", paste(.toUTF8(unread), collapse = ", ")),
       export = list(format = "technosmart", file = p$file, tag_id = tag_ids, events = events,
                     duplicates_removed = sum(dup), source_units = source_units))
}
