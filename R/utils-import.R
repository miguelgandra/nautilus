# Import normalization and manufacturer-specific readers.

#' @import utils
#' @import stats
#' @import graphics
#' @import grDevices
#' @import data.table
NULL


#####################################################################################
## Coerce strings to UTF-8 ##########################################################
#####################################################################################

#' Coerce character vector to valid UTF-8
#'
#' @description Returns a UTF-8 version of `x`. Elements that are not already valid
#' UTF-8 are assumed to be Latin-1 (the encoding used by several tag exporters, e.g.
#' CATS mini-diary CSVs) and re-encoded accordingly. This makes downstream string
#' matching robust to mixed-encoding inputs.
#' @param x A character vector.
#' @return A UTF-8 character vector of the same length.
#' @note This function is intended for internal use within the `nautilus` package.
#' @keywords internal
#' @noRd

.toUTF8 <- function(x) {
  x <- as.character(x)
  # flag elements whose bytes are NOT valid UTF-8 (is.na marks invalid)
  invalid <- is.na(iconv(x, "UTF-8", "UTF-8"))
  # Valid UTF-8 bytes are often flagged "unknown" by readers (e.g. data.table::fread).
  # Mark them as UTF-8 explicitly rather than re-encoding from the native charset,
  # which would corrupt them in a non-UTF-8 (e.g. C) locale.
  Encoding(x[!invalid]) <- "UTF-8"
  # Remaining bytes are assumed Latin-1 (used by some tag exporters) and converted.
  if (any(invalid)) x[invalid] <- iconv(x[invalid], from = "Latin1", to = "UTF-8", sub = "byte")
  x
}


#####################################################################################
## Normalize column headers for robust matching ####################################
#####################################################################################

#' Normalize a column header for robust, encoding-tolerant matching
#'
#' @description Canonicalizes raw CSV column names so that headers exported by
#' different tag firmwares/locales compare equal. It folds visually-confusable
#' Unicode symbols that frequently differ between exporters, collapses whitespace,
#' and lower-cases the result. Specifically it maps:
#' \itemize{
#'   \item the degree sign (U+00B0) and the masculine ordinal indicator (U+00BA,
#'     a common mojibake/typo for degrees) to the token \code{"deg"};
#'   \item the micro sign (U+00B5) and the Greek small mu (U+03BC) to \code{"u"};
#'   \item the superscript two (U+00B2) to \code{"2"}.
#' }
#' Inputs are first coerced to UTF-8 via `.toUTF8`, so Latin-1 headers are handled.
#' @param x A character vector of column names.
#' @return A normalized character vector suitable for equality comparison.
#' @note This function is intended for internal use within the `nautilus` package.
#' @keywords internal
#' @noRd

.normalizeHeader <- function(x) {
  x <- .toUTF8(x)
  # fold visually-confusable symbols; build them from code points so the source
  # stays ASCII, and use fixed = TRUE so matching is locale-independent
  deg   <- intToUtf8(0x00B0)  # degree sign
  ord   <- intToUtf8(0x00BA)  # masculine ordinal indicator (common typo/mojibake for degrees)
  micro <- intToUtf8(0x00B5)  # micro sign
  mu    <- intToUtf8(0x03BC)  # Greek small letter mu
  sup2  <- intToUtf8(0x00B2)  # superscript two
  x <- gsub(deg,   "deg", x, fixed = TRUE)
  x <- gsub(ord,   "deg", x, fixed = TRUE)
  x <- gsub(micro, "u",   x, fixed = TRUE)
  x <- gsub(mu,    "u",   x, fixed = TRUE)
  x <- gsub(sup2,  "2",   x, fixed = TRUE)
  x <- tolower(trimws(x))                 # case-insensitive, trim ends
  x <- gsub("\\s+", " ", x)               # collapse internal whitespace
  x
}


#####################################################################################
## Convert sensor units  ############################################################
#####################################################################################

#' Convert Sensor Values Between Common Measurement Units
#'
#' Standardizes sensor measurements by converting between different units, ensuring consistent
#' units for downstream analysis. All gyroscope values are converted to rad/s and all
#' acceleration values to g (standard gravity) by default.
#'
#' @param value Numeric vector of values to convert
#' @param from.unit Character string specifying the current unit of measurement.
#'   Supported acceleration units: "m/s2", "g"
#'   Supported gyroscope units: "rad/s", "deg/s", "mrad/s"
#'   Supported temperature units: "C" (Celsius), "F" (Fahrenheit), "K" (Kelvin)
#'   Supported depth/pressure units: "m" (meters), "dbar" (decibar), "bar")
#'   Supported magnetic units: "uT" (microtesla), "nT" (nanotesla), "mG" (milligauss)
#'   Supported oxygen concentration units: "umol/L", "mg/L". Air saturation uses "% air sat.".
#'   Supported speed units: "m/s", "km/h", "knot", "mph"
#'   Other supported units: "" (unitless)
#' @param to.unit Character string specifying the target unit of measurement.
#'   Use "" or NA for unitless values. If NULL, converts to standard units:
#'   - Accelerometer data → "g"
#'   - Gyroscope data → "rad/s"
#'   - Temperature data → "C"
#'   - Depth/Pressure data → "m"
#'   - Magnetic data → "uT"
#'   - Speed data → "m/s"
#'   - Other data → original units
#' @param verbose Logical. If `TRUE`, prints messages about the conversions performed.
#'
#' @return Numeric vector of converted values with the following guarantees:
#'   - Acceleration always returned in g (standard gravity, 9.80665 m/s²)
#'   - Gyroscopic data always returned in rad/s
#'   - Magnetometer data always returned in µT
#'   - Temperature always returned in °C
#'   - Depth always returned in meters
#'
#' @note This function is intended for internal use within the `nautilus` package.
#' @keywords internal


.convertUnits <- function(value, from.unit, to.unit = NULL, verbose = FALSE) {

  # Ensure input units are character and not empty/NA if not handled by default
  from.unit <- as.character(from.unit)
  if (length(from.unit) == 0 || is.na(from.unit) || from.unit == "") {
    if (verbose) cat(paste0("Warning: `from.unit` is missing or empty. No conversion performed.\n"))
    return(value)
  }

  # Handle NULL to.unit by converting to standard units
  if (is.null(to.unit)) {
    if (verbose) cat(paste0("Converting from '", from.unit, "' to standard unit.\n"))
    # standard unit for each recognized input; an unrecognized unit passes through unchanged (the former
    # fall-through case). A named-vector lookup replaces the former case_when call (base R, no dependency).
    standard_unit <- c(
      "m/s2" = "g",     "g"    = "g",
      "rad/s" = "rad/s", "deg/s" = "rad/s", "mrad/s" = "rad/s",
      "C" = "C",         "F"    = "C",      "K"    = "C",
      "m" = "m",         "dbar" = "m",      "bar"  = "m",
      "uT" = "uT",       "nT"   = "uT",     "mG"   = "uT",
      "m/s" = "m/s",     "km/h" = "m/s",    "knot" = "m/s", "mph" = "m/s",
      "umol/L" = "umol/L", "mg/L" = "umol/L", "% air sat." = "% air sat.")
    mapped  <- unname(standard_unit[from.unit])
    to.unit <- ifelse(is.na(mapped), from.unit, mapped)
  } else {
    to.unit <- as.character(to.unit)
    if (is.na(to.unit) || to.unit == "") {
      if (verbose) cat(paste0("Target unit is empty or NA. Returning original values (unitless).\n"))
      if (!is.numeric(value)) {
        warning(paste0("Attempting to convert to unitless, but value is not numeric. Returning original values."), call. = FALSE, immediate = TRUE)
      }
      return(value)
    }
  }

  # Return unchanged if units match
  if (from.unit == to.unit) {
    if (verbose) cat(paste0("Units match ('", from.unit, "'). No conversion needed.\n"))
    return(value)
  }

  # --- Acceleration conversions ---
  if (from.unit == "m/s2" && to.unit == "g") {
    if (verbose) cat(paste0("Converting acceleration from m/s", "\U00B2", " to g.\n"))
    return(value / 9.80665)
  } else if (from.unit == "g" && to.unit == "m/s2") {
    if (verbose) cat(paste0("Converting acceleration from g to m/s", "\U00B2", ".\n"))
    return(value * 9.80665)

    # --- Gyroscope conversions ---
  } else if (from.unit == "deg/s" && to.unit == "rad/s") {
    if (verbose) cat(paste0("Converting gyroscope from deg/s to rad/s.\n"))
    return(value * pi / 180)
  } else if (from.unit == "rad/s" && to.unit == "deg/s") {
    if (verbose) cat(paste0("Converting gyroscope from rad/s to deg/s.\n"))
    return(value * 180 / pi)
  } else if (from.unit == "mrad/s" && to.unit == "rad/s") {
    if (verbose) cat(paste0("Converting gyroscope from mrad/s to rad/s.\n"))
    return(value / 1000)
  } else if (from.unit == "rad/s" && to.unit == "mrad/s") {
    if (verbose) cat(paste0("Converting gyroscope from rad/s to mrad/s.\n"))
    return(value * 1000)
  } else if (from.unit == "mrad/s" && to.unit == "deg/s") {
    if (verbose) cat(paste0("Converting gyroscope from mrad/s to deg/s.\n"))
    return(value * (180 / pi) / 1000)
  } else if (from.unit == "deg/s" && to.unit == "mrad/s") {
    if (verbose) cat(paste0("Converting gyroscope from deg/s to mrad/s.\n"))
    return(value * (pi / 180) * 1000)

    # --- Temperature conversions ---
  } else if (from.unit == "C" && to.unit == "F") {
    if (verbose) cat(paste0("Converting temperature from Celsius to Fahrenheit.\n"))
    return((value * 9/5) + 32)
  } else if (from.unit == "F" && to.unit == "C") {
    if (verbose) cat(paste0("Converting temperature from Fahrenheit to Celsius.\n"))
    return((value - 32) * 5/9)
  } else if (from.unit == "C" && to.unit == "K") {
    if (verbose) cat(paste0("Converting temperature from Celsius to Kelvin.\n"))
    return(value + 273.15)
  } else if (from.unit == "K" && to.unit == "C") {
    if (verbose) cat(paste0("Converting temperature from Kelvin to Celsius.\n"))
    return(value - 273.15)
  } else if (from.unit == "F" && to.unit == "K") {
    if (verbose) cat(paste0("Converting temperature from Fahrenheit to Kelvin.\n"))
    return((value - 32) * 5/9 + 273.15)
  } else if (from.unit == "K" && to.unit == "F") {
    if (verbose) cat(paste0("Converting temperature from Kelvin to Fahrenheit.\n"))
    return((value - 273.15) * 9/5 + 32)

    # --- Pressure/Depth conversions ---
    # Hydrostatic approximation depth(m) = pressure(dbar) / (rho * g) * 1e4, with seawater
    # density rho ~ 1025 kg/m^3 and g ~ 9.81 m/s^2, giving 1 dbar ~ 0.9945 m. This is a
    # constant-factor approximation (true density varies with temperature/salinity/depth, and
    # the exact relationship is latitude-dependent), but is accurate to well under 1%.
  } else if (from.unit == "dbar" && to.unit == "m") {
    if (verbose) cat(paste0("Converting depth/pressure from decibar to meters (approx.).\n"))
    return(value * 0.9945)
  } else if (from.unit == "m" && to.unit == "dbar") {
    if (verbose) cat(paste0("Converting depth/pressure from meters to decibar (approx.).\n"))
    return(value / 0.9945)
  } else if (from.unit == "bar" && to.unit == "m") {
    if (verbose) cat(paste0("Converting depth/pressure from bar to meters (approx.).\n"))
    return(value * 9.945)
  } else if (from.unit == "m" && to.unit == "bar") {
    if (verbose) cat(paste0("Converting depth/pressure from meters to bar (approx.).\n"))
    return(value / 9.945)
  } else if (from.unit == "dbar" && to.unit == "bar") {
    if (verbose) cat(paste0("Converting pressure from decibar to bar.\n"))
    return(value / 10)
  } else if (from.unit == "bar" && to.unit == "dbar") {
    if (verbose) cat(paste0("Converting pressure from bar to decibar.\n"))
    return(value * 10)

    # --- Magnetic field conversions ---
  } else if (from.unit == "nT" && to.unit == "uT") {
    if (verbose) cat(paste0("Converting magnetic field from nanotesla to microtesla.\n"))
    return(value / 1000)
  } else if (from.unit == "uT" && to.unit == "nT") {
    if (verbose) cat(paste0("Converting magnetic field from microtesla to nanotesla.\n"))
    return(value * 1000)
  } else if (from.unit == "mG" && to.unit == "uT") {
    if (verbose) cat(paste0("Converting magnetic field from milligauss to microtesla.\n"))
    return(value / 10)
  } else if (from.unit == "uT" && to.unit == "mG") {
    if (verbose) cat(paste0("Converting magnetic field from microtesla to milligauss.\n"))
    return(value * 10)

    # --- Speed conversions ---
  } else if (from.unit == "km/h" && to.unit == "m/s") {
    if (verbose) cat(paste0("Converting speed from km/h to m/s.\n"))
    return(value / 3.6)
  } else if (from.unit == "m/s" && to.unit == "km/h") {
    if (verbose) cat(paste0("Converting speed from m/s to km/h.\n"))
    return(value * 3.6)
  } else if (from.unit == "knot" && to.unit == "m/s") {
    if (verbose) cat(paste0("Converting speed from knots to m/s.\n"))
    return(value * 0.514444)
  } else if (from.unit == "m/s" && to.unit == "knot") {
    if (verbose) cat(paste0("Converting speed from m/s to knots.\n"))
    return(value / 0.514444)
  } else if (from.unit == "mph" && to.unit == "m/s") {
    if (verbose) cat(paste0("Converting speed from mph to m/s.\n"))
    return(value * 0.44704)
  } else if (from.unit == "m/s" && to.unit == "mph") {
    if (verbose) cat(paste0("Converting speed from m/s to mph.\n"))
    return(value / 0.44704)
  } else if (from.unit == "mg/L" && to.unit == "umol/L") {
    return(value * (1000 / 31.998))
  } else if (from.unit == "umol/L" && to.unit == "mg/L") {
    return(value * (31.998 / 1000))

    # --- Fallback for unsupported conversions ---
  } else {
    warning(paste("No conversion defined from", from.unit, "to", to.unit,
                  "- returning original values for column."), call. = FALSE, immediate = TRUE)
    return(value)
  }
}


##################################################################################################
##################################################################################################
##################################################################################################

#######################################################################################################
# Shared coercion contract for user-supplied columns ##################################################
#######################################################################################################

#' Coerce user-supplied table columns to numeric, reporting any that arrived as FACTORS.
#'
#' A factor here is almost always a symptom, not an intent: the table was read with
#' `stringsAsFactors = TRUE` (the default before R 4.0, and still reachable via `read.csv`), which means
#' other columns in the same file may be affected too. Coercing via labels gives the right answer, but
#' the user is told, because the underlying read is what needs fixing.
#'
#' @param df data.frame. @param cols character. Columns to coerce (missing ones are skipped).
#' @param what character. What to call the table in the message.
#' @keywords internal
#' @noRd
.coerceNumericCols <- function(df, cols, what) {
  cols <- intersect(cols, names(df))
  fac <- cols[vapply(cols, function(c) is.factor(df[[c]]), logical(1))]
  for (c in cols) df[[c]] <- .asNumericSafe(df[[c]])
  if (length(fac))
    cli::cli_warn(c("{length(fac)} numeric column{?s} in {.arg {what}} arrived as {.cls factor}: {.val {fac}}.",
                    "i" = "Read with {.code stringsAsFactors = FALSE}; other columns in that file may be affected too."))
  df
}

#' Numeric coercion for a user-supplied data column.
#'
#' `as.numeric()` on a FACTOR returns its integer LEVEL CODES, not its values. Applied blind to a column
#' the user named, that silently substitutes 1..nlevels for the real measurements: a factor depth column
#' of 100/200/300 m becomes 1/2/3, and every figure and summary built on it is wrong while looking
#' entirely plausible. Factors therefore go via their labels; everything else is coerced directly.
#'
#' Text that does not parse becomes `NA` rather than an error, so callers can decide whether an unusable
#' column is fatal or merely skipped - but they must decide, rather than plotting the NAs.
#' @keywords internal
#' @noRd
.asNumericSafe <- function(z) {
  if (is.factor(z)) z <- as.character(z)
  suppressWarnings(as.numeric(z))
}

# CATS / CEiiA sensor files

#######################################################################################################
# read_cats(): the CATS / CEiiA format reader #########################################################
#######################################################################################################
#
# The per-manufacturer PARSING stage of ingestion, extracted from importTagData() so that the rest of the
# import (deployment discovery, metadata, co-deployed Wildlife Computers streams, tag assembly, saving)
# is format-agnostic and a new logger only needs a new reader.
#
# Contract: files on disk -> a canonical sensor frame. It reads and merges the deployment's sensor CSVs,
# maps the header onto nautilus sensor roles, parses the timestamps, drops caller-specified channels,
# reads the paired sidecar and converts every channel to canonical units (g / rad/s / uT). What it
# returns is exactly what `buildTagData()`/the tag assembly needs as input.
#
# Two rules keep it honest, both learned from the code it replaces:
#  1. It NEVER writes to the caller's deferred-issue collectors. Those are locals in importTagData()
#     mutated via `<-` and read by an on.exit closure; assigning to them from inside another function
#     frame would silently vanish and the verbose=0 warning channel would go quiet. Status is RETURNED
#     (`temp_status`, `timezone_mismatch`, `device_clock_mismatch`) and the caller collects.
#  2. It NEVER prints the per-deployment report. Logging in the original is interleaved with parsing
#     (exclusion -> attrs -> assembly -> sensors -> temp -> span -> sidecar -> timezone -> units), so
#     the reader returns report DATA (`assembly`, `unit_notes`, clock notes, ...) and the caller renders it
#     in that order - the pattern `.reportAssembly()` / `.reportSidecar()` already established.


#' The CATS column dialect: `colname -> sensor role + original unit`
#'
#' The header CATS multi-sensor tags write: separate `Date`/`Time` columns, SI-ish units (m/s2, mrad/s),
#' and paired depth/temperature channels. Kept as its own helper so the two dialects `read_cats()` handles
#' are readable side by side, but they compose into one table (\code{.defaultMappings}) because the reader
#' resolves any header against all of them at once - it does not first decide which dialect a folder is.
#' @return A character matrix of `colname, sensor, units` rows.
#' @keywords internal
#' @noRd
.catsMappings <- function() {
  rbind(
    c("Date (UTC)", "date", "UTC"),
    c("Time (UTC)", "time", "UTC"),
    c("Accelerometer X [m/s\u00b2]", "ax", "m/s2"),
    c("Accelerometer Y [m/s\u00b2]", "ay", "m/s2"),
    c("Accelerometer Z [m/s\u00b2]", "az", "m/s2"),
    c("Gyroscope X [mrad/s]", "gx", "mrad/s"),
    c("Gyroscope Y [mrad/s]", "gy", "mrad/s"),
    c("Gyroscope Z [mrad/s]", "gz", "mrad/s"),
    c("Magnetometer X [\u00b5T]", "mx", "uT"),
    c("Magnetometer Y [\u00b5T]", "my", "uT"),
    c("Magnetometer Z [\u00b5T]", "mz", "uT"),
    c("Depth (200bar) [m]", "depth", "m"),
    c("Depth (200bar) 1 [m]", "depth", "m"),
    c("Depth (100bar) [m]", "depth", "m"),
    c("Temperature (depth) [\u00b0C]", "temp", "C"),
    c("Depth (200bar) 2 [\u00b0C]", "temp", "C")
    # NOTE: "Temp. (magnet.) [\u00b0C]" and "Temperature (imu) [\u00b0C]" are deliberately NOT mapped
    # here - they report tag electronics (magnetometer chip / IMU board) temperature, not water
    # temperature, and are blacklisted by the caller (see `temp_blacklist`).
  )
}


#' The CEiiA column dialect: `colname -> sensor role + original unit`
#'
#' The header CEiiA archival tags write: a single `Date` datetime column, g / deg/s units, and the paddle
#' channels (`Ticks/s`, `Velocity`) that CATS tags lack. Shares no header literal with the CATS dialect
#' (CATS writes `Date (UTC)` / `Accelerometer X [m/s2]`, CEiiA writes `Date` / `Ax (g)`), which is why the
#' format can be identified by resolving a header through the mappings rather than matching any one string:
#' see \code{.catsConfirm}.
#' @return A character matrix of `colname, sensor, units` rows.
#' @keywords internal
#' @noRd
.ceiiaMappings <- function() {
  rbind(
    c("Date", "datetime", "UTC"),
    c("Ax (g)", "ax", "g"),
    c("Ay (g)", "ay", "g"),
    c("Az (g)", "az", "g"),
    c("Gx (\u00b0/s)", "gx", "deg/s"),
    c("Gy (\u00b0/s)", "gy", "deg/s"),
    c("Gz (\u00b0/s)", "gz", "deg/s"),
    c("Mx (\u00b5T)", "mx", "uT"),
    c("My (\u00b5T)", "my", "uT"),
    c("Mz (\u00b5T)", "mz", "uT"),
    c("Temperature (\u00b0C)", "temp", "C"),
    c("Depth (m)", "depth", "m"),
    c("Oxygen (umol/L)", "oxygen", "umol/L"),
    c("Oxygen (\u00b5mol/L)", "oxygen", "umol/L"),
    c("Oxygen (mg/L)", "oxygen", "mg/L"),
    c("Oxygen (% air sat.)", "oxygen_sat", "% air sat."),
    c("Ticks/s", "paddle_freq", "Hz"),
    c("Velocity (ticks/s)", "paddle_freq", "Hz"),
    c("Velocity (m/s)", "paddle_speed", "m/s")
  )
}


#' The built-in CATS + CEiiA column mappings, combined
#'
#' The single table `read_cats()` resolves every header against, and the basis of the format detector
#' (\code{.catsConfirm}). The two dialects (\code{.catsMappings}, \code{.ceiiaMappings}) are separate for
#' readability but concatenated here on purpose: the reader identifies neither dialect explicitly, it just
#' maps whatever columns a folder's CSV carries onto sensor roles - so a mixed or partial header resolves
#' as far as it can against the union. Order is CATS-then-CEiiA; nothing downstream depends on it, and the
#' dialects share no header literal, so no row can shadow another.
#' @return A data.frame with columns `colname`, `sensor`, `units`.
#' @keywords internal
#' @noRd
.defaultMappings <- function() {
  out <- as.data.frame(rbind(.catsMappings(), .ceiiaMappings()), stringsAsFactors = FALSE)
  colnames(out) <- c("colname", "sensor", "units")
  out
}


#' Probe one candidate sensor CSV: header only, never data
#'
#' Reads just the header and resolves it against a mapping table. Shared by `.assembleSensorData()` (which
#' picks the primary file) and `.catsConfirm()` (which decides whether this is a CATS folder at all), so
#' "what makes a CSV usable" has ONE definition rather than drifting between the reader and the detector.
#'
#' Cheap by contract: candidates reach several GB, so this must stay `nrows = 0`.
#'
#' @param f Path to a candidate CSV.
#' @param active_mapping,active_mapping_norm The mapping table and its normalised header.
#' @param blacklist_norm Normalised names of blacklisted (electronics) temperature columns.
#' @return list(file, mapping, schema, sensors, channels, has_dt, size), or NULL when the header is
#'   unreadable or resolves to nothing. `channels` excludes the date/time roles - a file carrying only a
#'   bare `Date` column resolves a role but no CHANNEL, which is what keeps Wildlife Computers sidecars
#'   (Locations, Histos, ...) from looking like sensor data.
#' @keywords internal
#' @noRd
.probeSensorCSV <- function(f, active_mapping, active_mapping_norm, blacklist_norm = character(0)) {
  # The LITE header is fixed. Inferring it from a sample of ragged optode rows can hide a valid export.
  first <- tryCatch(readLines(f, n = 1L, warn = FALSE), error = function(e) character(0))
  # CATS exports may contain Latin-1 headers. Preserve their bytes until header normalization.
  lite_header <- unlist(strsplit(sub("^\ufeff", "", first, useBytes = TRUE), ",",
                                 fixed = TRUE, useBytes = TRUE), use.names = FALSE)
  header <- if (.isCEiiALiteOxygen(lite_header)) lite_header else
    tryCatch(names(data.table::fread(f, nrows = 0)), error = function(e) NULL)
  if (is.null(header) || !length(header)) return(NULL)
  fm <- .buildFileMapping(header, active_mapping, active_mapping_norm, blacklist_norm)
  if (is.null(fm)) return(NULL)
  sensors <- sort(unique(fm$sensor_name_out))
  list(file = f, header = header, mapping = fm,
       schema = paste(sensors, collapse = "+"),
       sensors = sensors,
       channels = setdiff(sensors, c("date", "time", "datetime")),
       has_dt = ("datetime" %in% sensors) || all(c("date", "time") %in% sensors),
       size = file.info(f)$size)
}


#' Is this positively a CATS/CEiiA folder?
#'
#' The `confirm` half of the `cats` entry's detection (see `.readerFormats`). Content-based, and derived
#' rather than invented: it asks exactly what `.assembleSensorData()` asks when picking a primary file with
#' `required.sensors = NULL` - does SOME candidate CSV's header resolve, through the built-in mappings, to a
#' datetime plus at least one real sensor channel? So `detect("cats")` means precisely "read_cats(), using
#' built-in mappings, would find a usable file here".
#'
#' Semantic, not lexical, because the two dialects share no header literal (see `.defaultMappings`): any
#' regex catching CATS misses CEiiA. Routing through `.normalizeHeader()` also inherits its encoding folding,
#' which matters - real CATS headers are Latin-1 and write the degree sign in ways a naive conversion drops.
#'
#' Built-in mappings ONLY, never the user's `import.mapping`: detection must be an intrinsic property of the
#' folder, not a function of an unrelated argument (a user mapping three columns of any CSV would otherwise
#' make that folder "cats"). The documented consequence is that a custom exporter needs `format = "cats"`.
#'
#' EVERY candidate is probed, never just the first or largest: real deployments hold a raw multi-GB export
#' beside a derived/mangled one, and which is "largest" is a coin flip.
#' @param folder,sensor.subdirectory As passed to `importTagData()`.
#' @return TRUE / FALSE. Never errors.
#' @keywords internal
#' @noRd
.catsConfirm <- function(folder, sensor.subdirectory) {
  files <- .listSensorCSVs(folder, sensor.subdirectory)
  if (!length(files)) return(FALSE)
  map      <- .defaultMappings()
  map_norm <- .normalizeHeader(map$colname)
  ts_map <- .technoSmartMappings()
  ts_norm <- .normalizeHeader(ts_map$colname)
  for (f in files) {
    p <- .probeSensorCSV(f, map, map_norm)
    # >= 1 channel, not the accel triad: `.meetsRequirement(required.sensors = NULL)` accepts one channel,
    # so a depth/temp-only CATS export imports fine under format = "cats" and must stay identifiable under
    # "auto" - auto weaker than explicit is the worst failure mode for an opt-in convenience. Excluding the
    # date/time roles is what does the real work: it is why a WC sidecar with a bare `Date` column (which
    # resolves the CEiiA datetime row and nothing else) is not mistaken for sensor data.
    # A TechnoSmart export can also carry a column whose name happens to match a CEiiA sensor. The
    # TechnoSmart signature takes precedence for that file; a separate CATS CSV can still match.
    if (!is.null(p) && p$has_dt && length(p$channels) >= 1L &&
        is.null(.technoSmartProbe(f, ts_map, ts_norm))) return(TRUE)
  }
  FALSE
}


#' The supported raw formats, and what each reader needs to find its data
#'
#' The dispatch table for `importTagData(format=)` / the `tag_format` metadata role. Adding a format means
#' adding an entry here plus its reader file - nothing else.
#'
#' Each entry supplies TWO predicates, because the two questions are genuinely different:
#' \itemize{
#'   \item `has_data(folder, sensor.subdirectory)` - "can I find my data, GIVEN the user told me this is my
#'     format?" Used by the pre-flight, which must know whether a folder holds readable data before the loop
#'     ("a .csv under sensor.subdirectory" is only true of CATS). It may be permissive.
#'   \item `confirm(folder, sensor.subdirectory)` - "is this POSITIVELY my format?" Used only by
#'     `format = "auto"`. It must be content-based; "a file exists" is never a confirmation.
#' }
#' `detect` is COMPOSED from them, never authored (see `.withDetect`), which is what makes `has_data` safe to
#' leave permissive: the cats probe matches any folder with a CSV, and would be a catch-all as a detector.
#' @keywords internal
#' @noRd
.readerFormats <- function() {
  lapply(list(
    cats = list(
      label = "CATS / CEiiA",
      has_data = function(folder, sensor.subdirectory) {
        length(list.files(file.path(folder, sensor.subdirectory), pattern = "\\.csv$")) > 0L
      },
      confirm = .catsConfirm),
    little_leonardo = list(
      label = "Little Leonardo",
      has_data = function(folder, sensor.subdirectory) .llDetect(folder, sensor.subdirectory),
      confirm = .llConfirm),
    technosmart = list(
      label = "TechnoSmart",
      has_data = .technoSmartHasData,
      confirm = .technoSmartConfirm)
  ), .withDetect)
}


#' Compose a reader entry's `detect` from its `has_data` and `confirm`.
#'
#' `detect` is derived, not written by the reader author, so the invariant `detect => has_data` holds BY
#' CONSTRUCTION. That invariant matters because violating it fails SILENTLY: a folder that detect claims but
#' has_data denies is dropped by the pre-flight as "missing" and skipped with a "no sensor file found"
#' notice - a confident, wrong, quiet answer. Deriving it makes that unfalsifiable rather than a prose rule
#' the next reader author must remember.
#'
#' Both calls are wrapped: a detector that throws on a malformed folder must not take the run down.
#' @param e A reader entry with `has_data` and `confirm`.
#' @keywords internal
#' @noRd
.withDetect <- function(e) {
  force(e)
  e$detect <- function(folder, sensor.subdirectory) {
    ok <- function(fn) isTRUE(tryCatch(fn(folder, sensor.subdirectory), error = function(err) FALSE))
    ok(e$has_data) && ok(e$confirm)
  }
  e
}


#' Validate a format name against the dispatch table.
#'
#' @param x Format name(s) to check.
#' @param arg The argument name to blame in the error.
#' @param allow Extra values legal in THIS position but which are not readers (i.e. `"auto"`). Deliberately
#'   not listed under "Supported", so `"auto"` never advertises itself as a legal `tag_format` column value -
#'   and deliberately not an entry in `.readerFormats()`, which would legalise it everywhere at once and
#'   need a fake label and a switch branch.
#' @keywords internal
#' @noRd
.checkFormat <- function(x, arg = "format", allow = character(0)) {
  known <- names(.readerFormats())
  bad <- setdiff(unique(stats::na.omit(x)), c(known, allow))
  if (length(bad)) {
    .abort(c("Unsupported tag {cli::qty(length(bad))}format{?s}: {.val {bad}}.",
             "i" = "Supported: {.val {known}}."))
  }
  invisible(TRUE)
}


#' Determine the clock domain of the selected CATS timestamp columns
#'
#' The CATS export can carry two clocks: the sensor logging clock and a device/camera clock. The selected
#' CSV headers and `[logging]` sidecar block describe the former; `[device] utc_offset` describes the
#' latter and must never be used to reinterpret or shift sensor rows.
#' @keywords internal
#' @noRd

.catsClockStatus <- function(file_mapping, sidecar, timezone, ref) {
  roles <- file_mapping$sensor_name_out %in% c("date", "time", "datetime")
  time_headers <- file_mapping$colname_in_csv[roles]
  header_utc <- length(time_headers) > 0L &&
    all(grepl("(^|[^[:alpha:]])UTC([^[:alpha:]]|$)", time_headers, ignore.case = TRUE))
  header_local <- length(time_headers) > 0L &&
    any(grepl("(^|[^[:alpha:]])local([^[:alpha:]]|$)", time_headers, ignore.case = TRUE))

  logging_offset <- if (!is.null(sidecar) && !is.null(sidecar$logging)) {
    sidecar$logging$utc_offset
  } else {
    NA_real_
  }
  if (length(logging_offset) != 1L || !is.finite(logging_offset)) logging_offset <- NA_real_

  # An explicit selected CSV header wins over general logging metadata. A selected local-time column is
  # intentionally governed by the public `timezone` argument; otherwise an explicit logging zone is the
  # best available source declaration.
  if (header_utc) {
    recording_offset <- 0
    source_label <- "Sensor columns are UTC"
  } else if (header_local) {
    recording_offset <- .tzOffsetHours(timezone, ref)
    source_label <- NULL
  } else if (is.finite(logging_offset)) {
    recording_offset <- logging_offset
    source_label <- if (logging_offset == 0) "[logging] is UTC" else "[logging] declares the sensor offset"
  } else {
    recording_offset <- NA_real_
    source_label <- NULL
  }

  requested_offset <- .tzOffsetHours(timezone, ref)
  timezone_mismatch <- is.finite(recording_offset) &&
    abs(recording_offset - requested_offset) > 1 / 3600
  timezone_note <- if (timezone_mismatch) {
    if (recording_offset == 0) {
      sprintf("%s but timezone is %s. Use timezone = \"UTC\".", source_label, timezone)
    } else {
      sprintf("Sensor offset is %gh but timezone %s is %gh.",
              recording_offset, timezone, round(requested_offset, 1))
    }
  } else {
    NULL
  }

  device_offset <- if (!is.null(sidecar) && !is.null(sidecar$device)) {
    sidecar$device$utc_offset
  } else {
    NA_real_
  }
  if (length(device_offset) != 1L || !is.finite(device_offset)) device_offset <- NA_real_

  # Only the sidecar can establish a device-versus-logging difference. Keep this separate from the
  # sensor/source warning: it is actionable for video alignment, not evidence that sensor rows are wrong.
  device_clock_mismatch <- is.finite(logging_offset) && is.finite(device_offset) &&
    abs(logging_offset - device_offset) > 1 / 3600
  # A device-clock timestamp needs this value added to place it in the logging clock domain. Return the
  # fact, not a console sentence: importTagData() deliberately uses a terse inline diagnostic and a more
  # explanatory final issue row, while getVideoClockCorrections() consumes the same sidecar provenance.
  suggested_video_shift_h <- if (device_clock_mismatch) logging_offset - device_offset else NA_real_

  list(recording_utc_offset = recording_offset,
       timezone_mismatch = timezone_mismatch, timezone_note = timezone_note,
       logging_utc_offset = logging_offset, device_utc_offset = device_offset,
       device_clock_mismatch = device_clock_mismatch,
       suggested_video_shift_h = suggested_video_shift_h)
}


#' Read a CATS/CEiiA deployment folder into a canonical sensor frame
#'
#' @param folder Path to the deployment folder.
#' @param sensor.subdirectory Subdirectory holding the sensor CSVs.
#' @param active_mapping,active_mapping_norm The resolved import mapping and its normalised header.
#' @param temp_blacklist_norm Normalised names of blacklisted (electronics) temperature columns.
#' @param required.sensors Channels that must be present, or NULL.
#' @param timezone Time zone the tag recorded its clock in.
#' @param import.sidecar Logical; read the paired sensor sidecar.
#' @param exclude.channels Character vector of channels to drop (resolved from deployment metadata by
#'   the caller). Applied BEFORE unit conversion, so the unit notes describe only retained channels -
#'   exactly as the original ordering did.
#' @param verbose Logical; passed to `.assembleSensorData()` for its own inline reporting.
#' @return A list: `data` (canonical frame, or NULL when unusable), `reason` (why, when `data` is NULL),
#'   `assembly` (pass-through for `.reportAssembly()`), `mapping`, `selected_cols`, `sidecar_info`,
#'   `temp_status`, `excluded`, sensor/source and device/logging clock diagnostics,
#'   `recording_utc_offset`, and `unit_notes`.
#' @keywords internal
#' @noRd
read_cats <- function(folder,
                      sensor.subdirectory,
                      active_mapping,
                      active_mapping_norm,
                      temp_blacklist_norm,
                      required.sensors,
                      timezone,
                      import.sidecar = TRUE,
                      exclude.channels = character(0),
                      verbose = FALSE, ambiguous = "error") {

  # ---- locate, probe and assemble the deployment's sensor CSVs -------------------------------------
  # probe every candidate CSV, keep the schema group of the largest usable file, and merge it using a
  # maximal-unique-coverage policy (resilient to overlapping fragments, duplicate exports and corrupt
  # trailing rows). Returns an assembled data.table with a parsed `datetime` column and renamed columns.
  assembly <- .assembleSensorData(
    folder = folder, sensor.subdirectory = sensor.subdirectory,
    active_mapping = active_mapping, active_mapping_norm = active_mapping_norm,
    temp_blacklist_norm = temp_blacklist_norm,
    required.sensors = required.sensors, timezone = timezone, verbose = verbose, ambiguous = ambiguous)

  # nothing usable: hand the reason back verbatim (the caller string-matches it to tell a pre-flighted
  # "no sensor CSV" folder from a genuine failure, so these strings are part of the contract)
  if (is.null(assembly$data)) {
    return(list(data = NULL, reason = assembly$reason, assembly = assembly, mapping = NULL,
                selected_cols = NULL, sidecar_info = NULL, temp_status = "none",
                excluded = character(0), timezone_mismatch = FALSE, timezone_note = NULL,
                device_clock_mismatch = FALSE, logging_utc_offset = NA_real_,
                device_utc_offset = NA_real_, suggested_video_shift_h = NA_real_,
                recording_utc_offset = NA_real_,
                unit_notes = character(0)))
  }

  sensor_data   <- assembly$data
  file_mapping  <- assembly$mapping
  # the copy that gets RECORDED. `file_mapping$colname_in_csv` itself must keep the file's own bytes -
  # it is what fread(select=) matches against - so normalise the record, never the key.
  selected_cols <- .toUTF8(file_mapping$colname_in_csv)

  # ---- drop channels the caller flagged unusable for this deployment -------------------------------
  # Dropping - rather than NA-ing - makes the channel simply ABSENT, so every downstream analysis skips
  # it through the package's partial-sensor support. Done BEFORE unit conversion so a dropped channel
  # never contributes to the conversion notes.
  excluded_channels <- intersect(exclude.channels, names(sensor_data))
  if (length(excluded_channels)) sensor_data[, (excluded_channels) := NULL]
  required_oxygen <- intersect(required.sensors, .oxygenChannels())
  absent_oxygen <- required_oxygen[!vapply(required_oxygen, function(ch) {
    any(is.finite(sensor_data[[ch]]))
  }, logical(1))]
  if (length(absent_oxygen)) {
    return(list(data = NULL, reason = paste("missing usable required channels:", paste(absent_oxygen, collapse = ", "))))
  }

  # ---- temperature reliability (returned, never collected here) ------------------------------------
  temp_status <- attr(file_mapping, "temp_status") %||% "none"

  # ---- sidecar + clock domains ---------------------------------------------------------------------
  # The sensor log and the device/camera clock are distinct. Sidecar calibration constants are retained
  # as provenance but never applied; clock metadata validate the caller's timezone and never shift rows.
  sidecar_info <- if (isTRUE(import.sidecar)) .readSidecar(assembly$primary_file) else NULL
  clock <- .catsClockStatus(file_mapping, sidecar_info, timezone, sensor_data$datetime[1])

  # ---- convert every sensor group to its canonical unit --------------------------------------------
  # `datetime` was resolved during assembly; unit conversion does not change its instants.
  sensor_groups <- list(
    accel = list(cols = c("ax", "ay", "az"), standard_unit = "g", label = "accel"),
    gyro  = list(cols = c("gx", "gy", "gz"), standard_unit = "rad/s", label = "gyro"),
    mag   = list(cols = c("mx", "my", "mz"), standard_unit = "uT", label = "mag")
  )
  unit_notes <- character(0)
  for (group_name in names(sensor_groups)) {
    group_info  <- sensor_groups[[group_name]]
    group_cols  <- group_info$cols
    group_label <- group_info$label
    group_units <- group_info$standard_unit

    # filter `file_mapping` to only the relevant columns present
    rows_to_select  <- file_mapping$sensor_name_out %in% group_cols & file_mapping$sensor_name_out %in% names(sensor_data)
    cols_to_process <- file_mapping[rows_to_select, c("sensor_name_out", "original_units_map")]
    if (nrow(cols_to_process) == 0) next

    cols_to_process$target_unit <- group_units
    conversion_needed <- any(
      cols_to_process$original_units_map != cols_to_process$target_unit &
        cols_to_process$target_unit != "" & !is.na(cols_to_process$target_unit))

    if (conversion_needed) {
      for (i_col in 1:nrow(cols_to_process)) {
        col_to_convert <- cols_to_process$sensor_name_out[i_col]
        original_unit  <- cols_to_process$original_units_map[i_col]
        target_unit    <- cols_to_process$target_unit[i_col]
        if (original_unit != target_unit && target_unit != "" && !is.na(target_unit)) {
          sensor_data[, (col_to_convert) := .convertUnits(get(col_to_convert), from.unit = original_unit,
                                                          to.unit = target_unit)]
        }
      }
      # record the unit(s) actually converted from, for a single merged note the caller renders
      src_units <- unique(cols_to_process$original_units_map[cols_to_process$original_units_map != group_units])
      unit_notes <- c(unit_notes, sprintf("%s %s -> %s", group_label, paste(src_units, collapse = "/"), group_units))
    }
  }

  list(data = sensor_data, reason = NULL, assembly = assembly, mapping = file_mapping,
       selected_cols = selected_cols, sidecar_info = sidecar_info,
       temp_status = temp_status, excluded = excluded_channels,
       timezone_mismatch = clock$timezone_mismatch, timezone_note = clock$timezone_note,
       device_clock_mismatch = clock$device_clock_mismatch,
       logging_utc_offset = clock$logging_utc_offset,
       device_utc_offset = clock$device_utc_offset,
       suggested_video_shift_h = clock$suggested_video_shift_h,
       recording_utc_offset = clock$recording_utc_offset,
       unit_notes = unit_notes, clock = assembly$clock, export = assembly$export,
       ancillary = if (!is.null(assembly$oxygen)) list(oxygen_qc = assembly$oxygen))
}

# Little Leonardo sensor files

#######################################################################################################
# read_little_leonardo(): the Little Leonardo format reader ###########################################
#######################################################################################################
#
# The second per-manufacturer reader, written against the contract read_cats() established: files on
# disk -> a canonical sensor frame, returning status and report DATA rather than printing or collecting.
#
# Little Leonardo archival loggers differ from the CATS/CEiiA exports in four ways that between them
# explain why importTagData() could never read them, and why the reader (not the caller) must absorb it:
#
#  1. The channels arrive in TWO files at DIFFERENT rates - `<id>_A.txt` (tri-axial acceleration, high
#     rate) and `<id>_DT.txt` (depth / temperature / video flag, typically 1 Hz) - and must be merged
#     onto one grid.
#  2. Neither file carries a real clock: the header reads `START DATE 0000/00/00`. The absolute start
#     comes from the deployment metadata (`start`), and every timestamp is synthesised from it plus the
#     rate. This is why `start` is part of this reader's signature and not of read_cats().
#  3. The rate is declared in the header as "N msec/point", not implied by timestamps.
#  4. The layout is a fixed header block followed by comma-separated columns with padding, a trailing
#     comma and no-leading-zero decimals (" .14,-.05, 1.34,").
#
# Acceleration is already recorded in g and depth/temperature in m/degC, so no unit conversion is needed
# - the frame is canonical as read.


#' Parse the sampling rate declared in a Little Leonardo header ("N msec/point" -> Hz)
#' @return Rate in Hz, or NA_real_ if the header does not declare one.
#' @keywords internal
#' @noRd
.llHeaderRate <- function(lines) {
  hit <- grep("msec/point", lines, fixed = TRUE, value = TRUE)
  if (!length(hit)) return(NA_real_)
  ms <- suppressWarnings(as.numeric(gsub("[^0-9.]", "", hit[1])))
  if (!length(ms) || !is.finite(ms) || ms <= 0) return(NA_real_)
  1000 / ms
}

#' Find the data start line of a Little Leonardo file (the line after the column header)
#'
#' The pattern must be anchored to the WHOLE column-header line, not just its first field: the title line
#' of a depth file reads "Depth, Temp, and Video Data", which a loose "^Depth," would match, silently
#' skipping to the wrong line and shifting every depth/temperature value. The last match inside the
#' header window is taken as a second guard (the column header is always the last non-data header line).
#' @return Number of lines to skip (up to and including the column header), or NA if none is found.
#' @keywords internal
#' @noRd
.llSkip <- function(lines, header_pattern) {
  hit <- grep(header_pattern, lines)
  if (!length(hit)) return(NA_integer_)
  as.integer(hit[length(hit)])   # skip up to AND including the column-header line
}

#' Split a Little Leonardo column-header line into trimmed channel names
#'
#' The header row - not `ncol()` - is what says how many channels a file really carries. Data rows in the
#' acceleration file end in a trailing comma, so `fread()` returns one more (all-NA) column than there are
#' channels; counting columns would therefore report an extra channel on every healthy file. The header
#' has no trailing field, so splitting it gives the true count and, more usefully, the names.
#' @return Character vector of non-empty column names (possibly length 0).
#' @keywords internal
#' @noRd
.llColumnNames <- function(line) {
  if (!length(line) || is.na(line[1])) return(character(0))
  nm <- trimws(strsplit(line[1], ",", fixed = TRUE)[[1]])
  nm[nzchar(nm)]
}

#' Locate a deployment's Little Leonardo files
#' @return A list with `accel` and `depth` paths (NA when absent).
#' @keywords internal
#' @noRd
.llDiscover <- function(folder, sensor.subdirectory = NULL) {
  dir <- if (!is.null(sensor.subdirectory) && nzchar(sensor.subdirectory) &&
             dir.exists(file.path(folder, sensor.subdirectory))) {
    file.path(folder, sensor.subdirectory)
  } else folder
  pick <- function(pat) {
    f <- list.files(dir, pattern = pat, full.names = TRUE, ignore.case = TRUE)
    if (length(f)) f[1] else NA_character_
  }
  list(accel = pick("_A\\.txt$"), depth = pick("_DT\\.txt$"))
}

#' Does this folder look like a Little Leonardo deployment?
#'
#' The reader's own discovery probe (`has_data` in `.readerFormats()`), kept beside it so a new format never
#' edits a central sniffer. It requires the accel file AND a signature header line, so it cannot claim a
#' folder in which it would find no file at all.
#'
#' The window is 12 lines, matching the reader's own (`read_little_leonardo` reads 12): a shorter one would
#' skip a folder the reader can read perfectly well, which under `format = "auto"` would make auto weaker
#' than an explicit `format = "little_leonardo"`.
#' @keywords internal
#' @noRd
.llDetect <- function(folder, sensor.subdirectory = NULL) {
  f <- .llDiscover(folder, sensor.subdirectory)
  if (is.na(f$accel)) return(FALSE)
  head_lines <- tryCatch(readLines(f$accel, n = 12L, warn = FALSE), error = function(e) character(0))
  any(grepl("ACCELERATION DATA", head_lines, fixed = TRUE)) ||
    any(grepl("msec/point", head_lines, fixed = TRUE))
}


#' Is this positively a Little Leonardo deployment?
#'
#' The `confirm` half of the `little_leonardo` entry (see `.readerFormats`). It asks the READER'S OWN
#' question rather than inventing cues: can the declared sampling rate be parsed? `importTagData()` never
#' passes `sampling.rate`, so a folder whose rate cannot be read is one `read_little_leonardo()` refuses
#' outright ("could not determine the sampling rate") - which makes this predicate never stricter than the
#' explicit format, and impossible to overfit to the single export available.
#'
#' It also cannot drift from the parser, because it IS the parser: if a sibling model declares its rate
#' differently, fixing `.llHeaderRate()` fixes the reader and detection together.
#'
#' This is what separates a real LL export from a look-alike: another vendor's file whose header merely says
#' "ACCELERATION DATA" passes `.llDetect()` (the title cue) but has no `msec/point` rate, so `confirm` - and
#' therefore `detect` - is FALSE.
#' @param folder,sensor.subdirectory As passed to `importTagData()`.
#' @return TRUE / FALSE. Never errors.
#' @keywords internal
#' @noRd
.llConfirm <- function(folder, sensor.subdirectory = NULL) {
  f <- .llDiscover(folder, sensor.subdirectory)$accel     # the same discovery; never widened
  if (is.na(f)) return(FALSE)
  head_lines <- tryCatch(readLines(f, n = 12L, warn = FALSE), error = function(e) character(0))
  hz <- .llHeaderRate(head_lines)
  is.finite(hz) && hz > 0
}


#' Read a Little Leonardo deployment folder into a canonical sensor frame
#'
#' @param folder Path to the deployment folder.
#' @param sensor.subdirectory Optional subdirectory holding the logger files; the folder itself is used
#'   when absent (Little Leonardo exports usually sit directly in the deployment folder).
#' @param start POSIXct. The instant the logger began recording (the raw carries no clock). Comes from
#'   the deployment metadata; without it the record cannot be placed in time and the read is refused.
#' @param timezone Display time zone; the POSIXct `start` always preserves its absolute instant.
#' @param sampling.rate Optional override (Hz); by default it is read from the file header.
#' @param exclude.channels Channels to drop (resolved from metadata by the caller).
#' @param verbose Unused; present for reader-contract symmetry with read_cats().
#' @return The reader contract: `data` (canonical frame, or NULL), `reason`, `assembly`, `mapping`,
#'   `selected_cols`, `sidecar_info`, `temp_status`, `excluded`, clock diagnostics,
#'   `recording_utc_offset`, `unit_notes`, `unread_columns` (channels the files declare but this reader does not read - one
#'   entry per file, `"<file>: <names>"`; the caller reports them), and
#'   `ancillary` - a named list of primary-tag ancillary streams parsed in-band, or
#'   `NULL`. Currently this carries `video` (the DT file's per-second camera-on flag, transition-encoded
#'   into `meta$ancillary$video` with the same shape as the WC wet/dry stream) when a video column is
#'   present and the camera recorded at all.
#' @keywords internal
#' @noRd
read_little_leonardo <- function(folder,
                                 sensor.subdirectory = NULL,
                                 start = NULL,
                                 timezone = "UTC",
                                 sampling.rate = NULL,
                                 exclude.channels = character(0),
                                 verbose = FALSE) {

  # the contract's failure shape: data = NULL + a reason the caller reports verbatim
  fail <- function(reason, assembly = NULL) {
    list(data = NULL, reason = reason, assembly = assembly, mapping = NULL, selected_cols = NULL,
         sidecar_info = NULL, temp_status = "none", excluded = character(0),
         timezone_mismatch = FALSE, timezone_note = NULL,
         device_clock_mismatch = FALSE, logging_utc_offset = NA_real_,
         device_utc_offset = NA_real_, suggested_video_shift_h = NA_real_,
         recording_utc_offset = NA_real_,
         unit_notes = character(0),
         unread_columns = character(0))
  }

  files <- .llDiscover(folder, sensor.subdirectory)
  if (is.na(files$accel)) return(fail("no sensor file: no Little Leonardo '_A.txt' acceleration file found"))

  head_lines <- tryCatch(readLines(files$accel, n = 12L, warn = FALSE), error = function(e) character(0))
  if (!length(head_lines)) return(fail(sprintf("could not read %s", basename(files$accel))))

  # rate: declared in the header ("N msec/point") unless the caller overrides it
  hz <- sampling.rate %||% .llHeaderRate(head_lines)
  if (!is.finite(hz) || hz <= 0) {
    return(fail("could not determine the sampling rate: no 'msec/point' header line (pass `sampling.rate`)"))
  }

  # the raw has no clock (START DATE 0000/00/00): the absolute start must be supplied
  if (is.null(start) || !inherits(start, "POSIXct") || length(start) != 1L || !is.finite(as.numeric(start))) {
    return(fail("no recording start time: Little Leonardo files carry no clock, so a `data_start` is required"))
  }

  # ---- acceleration (X/Y/Z, in g), skipping the header block ---------------------------------------
  skip_a <- .llSkip(head_lines, "^\\s*X\\s*,")
  if (is.na(skip_a)) return(fail(sprintf("unrecognised header in %s: no 'X , Y , Z' column row", basename(files$accel))))
  accel_names <- .llColumnNames(head_lines[skip_a])
  acc <- tryCatch(data.table::fread(files$accel, skip = skip_a, header = FALSE, fill = TRUE,
                                    showProgress = FALSE),
                  error = function(e) NULL)
  if (is.null(acc) || !nrow(acc) || ncol(acc) < 3L) return(fail(sprintf("could not parse %s", basename(files$accel))))
  acc <- acc[, 1:3]                                   # a trailing comma yields a 4th, empty column
  data.table::setnames(acc, c("ax", "ay", "az"))

  # Channels beyond X/Y/Z are NOT read. Some Little Leonardo models ("3M" in the model name) write the
  # tri-axial compass into columns 4-6 of this same file. Reading them would mean guessing their units,
  # which the downstream magnetometer calibration cannot do safely, so they are reported as unread rather
  # than silently dropped (the caller renders this) or silently mapped.
  a_unread <- if (length(accel_names) > 3L) accel_names[-(1:3)] else character(0)

  n <- nrow(acc)
  dt <- acc
  # Resolve the supplied instant once; elapsed seconds preserve cadence through DST transitions.
  resolved <- .resolveTagTime(start, timezone)
  resolved$clock$generated <- TRUE
  dt[, datetime := resolved$datetime + (seq_len(.N) - 1L) / hz]
  .validateInstants(dt$datetime)

  # ---- depth / temperature (lower rate, separate file) ---------------------------------------------
  # expanded onto the acceleration grid by whole-second index, which is how the two streams relate: the
  # DT file carries one row per second of the same recording.
  n_dt <- 0L
  video_anc <- NULL                                   # video-coverage ancillary (meta$ancillary$video), if any
  d_unread <- character(0)
  if (!is.na(files$depth)) {
    dhead <- tryCatch(readLines(files$depth, n = 10L, warn = FALSE), error = function(e) character(0))
    skip_d <- .llSkip(dhead, "^\\s*Depth\\s*,")
    if (!is.na(skip_d)) {
      depth_names <- .llColumnNames(dhead[skip_d])
      # The third column is a camera flag ONLY when the header says so. A propeller ("P" in the model
      # name) logger puts its own channel here, and a column count cannot tell the two apart - both are
      # three wide. Encoding a speed trace as camera-on coverage would fabricate a result, so the name
      # decides, and anything unrecognised is left unread and reported.
      third_is_video <- length(depth_names) >= 3L && grepl("video", depth_names[3L], ignore.case = TRUE)
      dtemp <- tryCatch(data.table::fread(files$depth, skip = skip_d, header = FALSE, fill = TRUE,
                                          showProgress = FALSE),
                        error = function(e) NULL)
      if (!is.null(dtemp) && nrow(dtemp) && ncol(dtemp) >= 2L) {
        n_dt <- nrow(dtemp)
        keep <- min(ncol(dtemp), 3L)
        dtemp <- dtemp[, seq_len(keep), with = FALSE]
        data.table::setnames(dtemp, c("depth", "temp", if (third_is_video) "video" else "col3")[seq_len(keep)])
        if (length(depth_names) >= 3L && !third_is_video) d_unread <- c(d_unread, depth_names[3L])
        if (length(depth_names) > 3L) d_unread <- c(d_unread, depth_names[-(1:3)])
        idx <- ((seq_len(n) - 1L) %/% as.integer(round(hz))) + 1L
        idx[idx > n_dt] <- n_dt                       # a short DT file holds the last value
        dt[, depth := dtemp$depth[idx]]
        if ("temp" %in% names(dtemp)) dt[, temp := dtemp$temp[idx]]

        # The DT file's third column is a per-second 0/1 flag: was the on-board camera recording? It is
        # coverage metadata, NOT a measurand, so it is preserved as a transition-encoded ancillary stream
        # (meta$ancillary$video) - the same shape as the WC wet/dry stream - rather than a sensor channel.
        # Mapped onto the sensor timeline by the same whole-second index as depth/temp, then encoded.
        if ("video" %in% names(dtemp)) {
          von <- suppressWarnings(as.numeric(dtemp$video[idx])) != 0
          von[is.na(von)] <- FALSE
          if (any(von)) {
            enc <- .transitionEncode(dt$datetime, von)
            video_anc <- list(source = "Little Leonardo video flag", encoding = "transitions",
                              data = data.frame(datetime = enc$datetime, video = enc$state))
          }
        }
      }
    }
  }

  # ---- caller-specified channel drops (before any conversion, per the reader contract) -------------
  excluded_channels <- intersect(exclude.channels, names(dt))
  if (length(excluded_channels)) dt[, (excluded_channels) := NULL]

  present <- intersect(.sensorChannels(), names(dt))
  if (!length(present)) return(fail("no usable sensor channels were read"))
  data.table::setcolorder(dt, c("datetime", present))

  # report data the caller renders (mirrors read_cats' shape). Acceleration is recorded in g and depth in
  # metres, so nothing is converted - the note records the synthesis instead, which is the fact a user
  # needs to see for a logger whose timestamps nautilus invented.
  assembly <- list(primary_file = files$accel,
                   decisions = sprintf("%s (%s rows) + %s (%s rows)",
                                       basename(files$accel), format(n, big.mark = ","),
                                       if (is.na(files$depth)) "no _DT.txt" else basename(files$depth),
                                       format(n_dt, big.mark = ",")),
                   n_files = sum(!is.na(c(files$accel, files$depth))), n_excluded = 0L,
                   duplicates_removed = 0L, reason = NULL)

  # channels the file declares but this reader does not yet read, named per file so the caller can say
  # exactly what was left behind (see `unread_columns` in the return contract)
  unread_columns <- c(
    if (length(a_unread)) sprintf("%s: %s", basename(files$accel), paste(a_unread, collapse = ", ")),
    if (length(d_unread)) sprintf("%s: %s", basename(files$depth), paste(d_unread, collapse = ", "))
  )

  list(data = dt, reason = NULL, assembly = assembly, mapping = NULL,
       selected_cols = c("X", "Y", "Z", if (!is.na(files$depth)) c("Depth", "Temp")),
       sidecar_info = NULL, temp_status = "none", excluded = excluded_channels,
       timezone_mismatch = FALSE, timezone_note = NULL,
       device_clock_mismatch = FALSE, logging_utc_offset = NA_real_,
       device_utc_offset = NA_real_, suggested_video_shift_h = NA_real_,
       recording_utc_offset = .tzOffsetHours(resolved$clock$source_timezone, start),
       clock = resolved$clock,
       ancillary = if (!is.null(video_anc)) list(video = video_anc) else NULL,
       unread_columns = unread_columns,
       unit_notes = sprintf("timestamps synthesised from data_start + %g Hz (header)", hz))
}

# TechnoSmart archival CSV reader ----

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

# Ancillary stream interface

#######################################################################################################
# read_wc() / attachAncillary(): the ancillary axis ###################################################
#######################################################################################################
#
# The SECOND axis of ingestion, orthogonal to the primary-format readers (read_cats / read_little_leonardo).
#
# A co-deployed Wildlife Computers tag is not a "format" of the primary logger - it is a separate device,
# with its own clock, contributing supporting streams (position fixes, a wet/dry signal). Folding it into
# the primary reader would couple every format to every ancillary source (a CATS+WC reader, an LL+WC
# reader, a CATS+acoustic reader...), which is exactly the combinatorial explosion the reader seam exists
# to prevent. So it gets its own reader, and attaches to an ALREADY-BUILT tag:
#
#     read_wc(files)  ->  ancillary records  ->  attachAncillary(tag, anc, align = ...)  ->  tag
#
# attachAncillary() is the single home for clock alignment. Adding another ancillary source (an acoustic
# receiver, a light logger) means a new reader plus, usually, an existing align strategy - and no change
# to any primary reader, to buildTagData(), or to the alignment logic itself.
#
# This module holds the generic ancillary record validation and attachment interface. The WC reader
# and its device-specific parsing and alignment helpers are grouped in R/utils-wc.R.
#
# `kind` is TRANSPORT metadata used to dispatch the attach; it is deliberately NOT stored. What lands in
# `meta$ancillary$<name>` keeps the exact shape downstream already reads (processTagData()'s depth-drift
# correction consumes `meta$ancillary$dry$data`), so this extraction changes no stored contract.


#' Validate an in-flight ancillary record.
#'
#' A lightweight typed list rather than an S3 class: dispatch is a `switch` over a handful of kinds,
#' validation is this function, and the record is internal plumbing between a reader and the attach - so a
#' class would add ceremony to the object model without buying anything (see DESIGN_INGESTION.md 8).
#' @param x A list with `kind` ("positions" / "events" / "channel"), `source`, and `data`.
#' @keywords internal
#' @noRd
.validateAncillary <- function(x, arg = "ancillary") {
  if (!is.list(x) || is.null(x$kind) || is.null(x$data)) {
    .abort("{.arg {arg}} must be a list with at least {.field kind} and {.field data}.")
  }
  if (!x$kind %in% c("positions", "events", "channel")) {
    .abort(c("Unknown ancillary kind {.val {x$kind}}.",
             "i" = "Supported: {.val {c('positions', 'events', 'channel')}}."))
  }
  invisible(TRUE)
}


#' Align a co-deployed device's streams onto the primary tag's clock and attach them
#'
#' The one place clock alignment lives. A co-deployed tag runs its own clock, offset from the primary's by
#' anything from seconds to many minutes; that offset is invisible without a shared signal, yet it silently
#' corrupts every step that combines the streams (the depth zero-offset correction, dead-reckoning anchors).
#'
#' One strategy exists today: `"depth-xcorr"` (WC) cross-correlates the two devices' depth traces - the same
#' physical quantity logged by both - and shifts the WC-clock streams onto the primary timeline. It is
#' conservative: it abstains and shifts nothing when the evidence is weak, recording why.
#'
#' The argument is the seam for future sources whose clock is trustworthy enough to join as-is (GPS/UTC), or
#' that share some other signal. Anything else is an error rather than a silent pass-through: a strategy that
#' quietly stored streams WITHOUT a provenance record would repeat the exact bug this attach was written to
#' avoid. Implementing a new one means emitting an `info` record too - not skipping it.
#'
#' To disable alignment for a WC deployment, use the control (`alignmentControl(method = "none")`), which
#' still records that the aligner was switched off.
#' @param data The primary sensor frame (needs `datetime` and `depth`) - the alignment reference.
#' @param anc A list of ancillary records from `read_wc()` (or empty).
#' @param align A `nautilus_alignment` control (see \code{alignmentControl}).
#' @param strategy Alignment strategy; see Details.
#' @return A list: `ancillary` (a named list ready to merge into `meta$ancillary`, in the exact shape
#'   downstream reads - `kind` stripped) and `info` (the alignment provenance, for reporting).
#' @keywords internal
#' @noRd
attachAncillary <- function(data, anc, align, strategy = "depth-xcorr") {
  # NOTE: no early return on an empty `anc`. The aligner is run even when there are no streams to shift,
  # because it still returns a provenance record saying why it abstained - and that record is stored for
  # EVERY deployment, including those with no co-deployed device. Short-circuiting here silently dropped
  # meta$ancillary$alignment from every WC-less tag.
  positions_anc <- anc$positions
  dry_anc       <- anc$dry
  archive_file  <- attr(anc, "archive_file")

  # `kind` is transport-only: the aligner and the stored record both use the original shape
  strip <- function(x) { if (is.null(x)) return(NULL); x$kind <- NULL; x }
  positions_anc <- strip(positions_anc); dry_anc <- strip(dry_anc)

  if (!identical(strategy, "depth-xcorr")) {
    .abort(c("Unsupported alignment {.arg strategy}: {.val {strategy}}.",
             "i" = "Supported: {.val {'depth-xcorr'}}.",
             "i" = "To disable alignment, use {.code alignmentControl(method = \"none\")}."))
  }
  aln <- .alignWCClocks(data, positions_anc, dry_anc, archive_file, align)
  positions_anc <- aln$positions_anc
  dry_anc       <- aln$dry_anc
  info          <- aln$info

  out <- list()
  if (!is.null(dry_anc))       out$dry       <- dry_anc
  if (!is.null(positions_anc)) out$positions <- positions_anc
  if (!is.null(info))          out$alignment <- info
  list(ancillary = out, info = info)
}

# Import preflight, file assembly, ancillary input and clock alignment.

# importTagData helpers ----

#######################################################################################################
# Import and standardise archival tag data ############################################################
#######################################################################################################

# The import loop records facts; these helpers own their presentation. Keeping the two separate lets a
# detailed deployment block stay terse while the final cohort report explains the same finding fully.
# Category and reason codes are internal contracts: tests and renderers may rely on them, but user-facing
# wording remains free to improve without changing the readers.
.importIssueSpecs <- function() {
  list(
    skipped_folder = list(title = "Skipped folders: no sensor file found", order = 1L),
    missing_data = list(title = "Missing data: no matching folder in data.folders", order = 2L),
    failed_import = list(title = "Folders could not be imported", order = 3L),
    sensor_timezone = list(title = "Sensor/source time-zone mismatch", order = 4L),
    clock_alignment = list(title = "Clock alignment not applied", order = 5L),
    temperature_discarded = list(title = "Temperature discarded: electronics sensor only", order = 6L),
    temperature_override = list(title = "Temperature override: electronics sensor used", order = 7L),
    device_clock = list(title = "Device clock mismatch", order = 8L),
    unread_channels = list(title = "Unread channels", order = 9L),
    wc_import = list(title = "Wildlife Computers import", order = 10L)
  )
}

.newImportIssue <- function(category, id, reason_code = NA_character_, details = list(), key = id) {
  list(category = as.character(category), id = as.character(id), key = as.character(key),
       reason_code = as.character(reason_code %||% NA_character_), details = details)
}

.formatClockOffset <- function(x) {
  if (length(x) != 1L || !is.finite(x)) return("unknown")
  x <- .noNegZero(x, 6)
  paste0(if (x > 0) "+" else "", format(x, trim = TRUE, scientific = FALSE), "h")
}

.formatImportIssueReason <- function(issue) {
  d <- issue$details
  switch(
    issue$category,
    failed_import = as.character(d$reason %||% "Unspecified import failure"),
    sensor_timezone = sub("[.]$", "", as.character(d$note %||% "Time-zone declarations disagree")),
    clock_alignment = switch(
      issue$reason_code,
      no_shared_depth_samples = "No shared depth samples",
      insufficient_overlap = {
        if (is.finite(d$overlap_seconds %||% NA_real_) && is.finite(d$minimum_minutes %||% NA_real_))
          sprintf("Insufficient depth overlap (%s < %g min)",
                  .fmt_duration(max(d$overlap_seconds, 0)), d$minimum_minutes)
        else "Insufficient depth overlap"
      },
      flat_reference_depth = "Reference depth too flat to align",
      degenerate_correlation = "Degenerate cross-correlation",
      search_edge = "Best lag at search edge (increase alignment max.lag)",
      no_wc_streams = "No Wildlife Computers streams to align",
      primary_depth_missing = "Primary tag has no depth channel",
      no_archive_depth = "No shared depth channel",
      alignment_disabled = "Alignment disabled",
      low_correlation = {
        if (is.finite(d$correlation %||% NA_real_) && is.finite(d$threshold %||% NA_real_))
          sprintf("Peak correlation too low (%.2f < %.2f)", d$correlation, d$threshold)
        else "Peak correlation too low"
      },
      sub("[.]$", "", as.character(d$reason %||% "Unspecified reason"))
    ),
    device_clock = {
      logging <- .formatClockOffset(d$logging_utc_offset %||% NA_real_)
      if (identical(logging, "0h")) logging <- "UTC"
      device <- .formatClockOffset(d$device_utc_offset %||% NA_real_)
      shift <- .formatClockOffset(d$suggested_video_shift_h %||% NA_real_)
      hint <- if (!identical(shift, "unknown")) paste0(" (Video may need ", shift, " shift)") else ""
      paste0("[logging] ", logging, " vs [device] ", device, hint)
    },
    unread_channels = as.character(d$columns %||% "Unspecified columns"),
    wc_import = as.character(d$reason),
    ""
  )
}

.groupImportIssues <- function(issues) {
  if (!length(issues)) return(list())
  specs <- .importIssueSpecs()
  rows <- data.frame(
    category = vapply(issues, `[[`, "", "category"),
    id = vapply(issues, `[[`, "", "id"),
    key = vapply(issues, `[[`, "", "key"),
    reason = vapply(issues, .formatImportIssueReason, ""),
    stringsAsFactors = FALSE
  )
  rows <- unique(rows)
  known <- names(sort(vapply(specs, `[[`, integer(1), "order")))
  categories <- unique(rows$category)
  categories <- c(known[known %in% categories], setdiff(categories, known))
  lapply(categories, function(category) {
    x <- rows[rows$category == category, , drop = FALSE]
    reasons <- unique(x$reason)
    detail <- vapply(reasons, function(reason) {
      ids <- unique(x$id[x$reason == reason])
      ids <- paste(ids, collapse = ", ")
      if (nzchar(reason)) paste0(reason, ": ", ids) else ids
    }, "")
    list(category = category,
         title = specs[[category]]$title %||% category,
         count = length(unique(x$key)),
         detail = unname(detail))
  })
}

.formatImportPreflight <- function(issues) {
  groups <- .groupImportIssues(Filter(function(x) x$category %in% c("missing_data", "skipped_folder"), issues))
  vapply(groups, function(g) {
    # These two categories deliberately have no sub-reason: their detail rows are plain ID lists.
    ids <- paste(g$detail, collapse = ", ")
    if (identical(g$category, "missing_data")) {
      sprintf("Missing data: %d metadata deployment%s had no matching folder in data.folders (%s)",
              g$count, if (g$count != 1L) "s" else "", ids)
    } else {
      sprintf("skipping %d folder%s (no sensor file found): %s",
              g$count, if (g$count != 1L) "s" else "", ids)
    }
  }, "")
}

.renderImportIssues <- function(lvl, issues) {
  groups <- .groupImportIssues(issues)
  if (lvl < 1L || !length(groups)) return(invisible(NULL))
  cli::cli_text("")
  .log_h2(lvl, "ISSUES", min_level = 1L)
  for (i in seq_along(groups)) {
    if (i > 1L) cli::cli_text("")
    heading <- sprintf("%s (%d)", groups[[i]]$title, groups[[i]]$count)
    cli::cli_alert_warning("{.strong {heading}}")
    for (detail in groups[[i]]$detail) .log_issue_detail(lvl, detail)
  }
  invisible(NULL)
}

.warnImportIssues <- function(issues) {
  for (group in .groupImportIssues(issues)) {
    warning(paste(c(sprintf("%s (%d)", group$title, group$count),
                    paste0("  - ", group$detail)), collapse = "\n"), call. = FALSE)
  }
  invisible(NULL)
}

################################################################################
# Internal helpers for multi-CSV ingestion #####################################
################################################################################

#' List candidate sensor CSV files in an individual's sensor subdirectory
#'
#' Returns full paths to plausible sensor CSVs, excluding Wildlife Computers
#' location files and zero-byte files.
#' @keywords internal
#' @noRd

.listSensorCSVs <- function(folder, sensor.subdirectory) {
  dir <- file.path(folder, sensor.subdirectory)
  if (!dir.exists(dir)) return(character(0))
  files <- list.files(dir, full.names = TRUE, pattern = "(?i)\\.csv$")
  if (!length(files)) return(files)
  # drop Wildlife Computers location files and empty files
  files <- files[!grepl("(Locations|_resume)\\.csv$", basename(files), ignore.case = TRUE)]
  info <- file.info(files)
  files[!is.na(info$size) & info$size > 0]
}

#' Build the sensor mapping for a single CSV header (normalized matching)
#'
#' Resolves each recognized header column to a standardized sensor name (priority = row order in
#' `active_mapping`, user `import.mapping` rows first). Temperature is special-cased: headers in
#' `blacklist_norm` (tag electronics temperature, not water) are never auto-mapped to `temp`, but
#' their presence is recorded so the caller can warn. The returned data.frame carries two attributes:
#' \code{temp_status} (one of "ok", "override", "blacklisted_only", "none") and
#' \code{temp_blacklisted_present} (the original blacklisted header labels found in this file).
#' @return A data.frame with columns colname_in_csv / sensor_name_out /
#'   original_units_map (plus the two attributes above), or NULL if no mappable columns are found.
#' @keywords internal
#' @noRd

.buildFileMapping <- function(header, active_mapping, active_mapping_norm, blacklist_norm = character(0)) {
  hnorm <- .normalizeHeader(header)
  rows <- list()
  for (j in seq_len(nrow(active_mapping))) {
    idx <- which(hnorm == active_mapping_norm[j])
    if (length(idx) > 0) {
      rows[[length(rows) + 1]] <- data.frame(
        colname_in_csv = header[idx[1]],
        sensor_name_out = active_mapping$sensor[j],
        original_units_map = active_mapping$units[j],
        stringsAsFactors = FALSE)
    }
  }
  if (!length(rows)) return(NULL)
  fm <- do.call(rbind, rows)
  fm <- fm[!duplicated(fm$sensor_name_out), ]

  # temperature reliability: which blacklisted (electronics) temp headers are physically present, and
  # whether the resolved `temp` (if any) came from one of them (only possible via explicit user mapping,
  # since the defaults never list blacklisted headers).
  blacklisted_present <- header[hnorm %in% blacklist_norm]
  temp_src <- fm$colname_in_csv[fm$sensor_name_out == "temp"]
  temp_status <- if (length(temp_src)) {
    if (.normalizeHeader(temp_src[1]) %in% blacklist_norm) "override" else "ok"
  } else if (length(blacklisted_present)) {
    "blacklisted_only"
  } else {
    "none"
  }
  attr(fm, "temp_status") <- temp_status
  attr(fm, "temp_blacklisted_present") <- blacklisted_present
  fm
}

#' Offset (in hours) of a civil zone at an instant, or a fixed UTC offset. Unknown labels stay unknown.
#' @keywords internal
#' @noRd
.tzOffsetHours <- function(tz, ref = Sys.time()) {
  zone <- tryCatch(.timeZoneSpec(tz), error = function(e) NULL)
  if (is.null(zone)) return(NA_real_)
  if (!is.null(zone$offset)) return(zone$offset / 3600)
  if (!length(ref) || !inherits(ref, "POSIXct") || !is.finite(as.numeric(ref[1]))) return(NA_real_)
  # Offset formatting avoids dropping the reference's fractional second and treating that loss as drift.
  offset <- format(ref[1], "%z", tz = zone$display)
  .timeZoneSpec(offset)$offset / 3600
}

#' Parse and attach a POSIXct `datetime` column to a freshly-read sensor table
#'
#' Handles a single datetime column or separate date + time columns. Raw strings are interpreted once;
#' POSIXct values already denote instants. No artificial epsilon or timezone shift is added.
#' @keywords internal
#' @noRd

.addDatetime <- function(d, file_mapping, timezone, ambiguous = "error", ceiia = FALSE) {
  sensors <- file_mapping$sensor_name_out
  if ("datetime" %in% sensors) {
    text <- if (ceiia) .normalizeCEiiAClock(d$datetime) else d$datetime
    parsed <- .parseTagClock(text, timezone, ambiguous)
    d[, datetime := parsed$datetime]
  } else if (all(c("date", "time") %in% sensors)) {
    parsed <- .parseTagClock(paste(d$date, d$time), timezone, ambiguous)
    d[, datetime := parsed$datetime]
    d[, c("date", "time") := NULL]
  } else .abort("No datetime or date + time columns were mapped.")
  data.table::setattr(d, "nautilus.clock", parsed$clock)
  d
}

#' Locate, probe and assemble all sensor CSVs for one individual
#'
#' Implements robust multi-CSV ingestion: it probes every candidate CSV
#' (header schema, datetime capability, required sensors, size), keeps the
#' schema group of the largest usable file (other schemas are treated as
#' separate devices and skipped), then assembles the group using a
#' maximal-unique-coverage policy - reading files largest-first and keeping
#' only rows that fall outside the time span already covered. This is resilient
#' to overlapping fragments, duplicate exports, and corrupt trailing rows.
#'
#' @return A list with elements: `data` (assembled data.table with a parsed
#'   `datetime` column and renamed sensor columns, or NULL), `mapping` (the
#'   primary file's column mapping), `reason` (why nothing was returned, when
#'   `data` is NULL), `decisions` (per-file log), `n_files`, `n_excluded`,
#'   and `duplicates_removed`.
#' @keywords internal
#' @noRd

.assembleSensorData <- function(folder, sensor.subdirectory, active_mapping,
                                active_mapping_norm, required.sensors, timezone,
                                temp_blacklist_norm = character(0),
                                verbose = TRUE, ambiguous = "error") {

  files <- .listSensorCSVs(folder, sensor.subdirectory)
  if (!length(files)) return(list(data = NULL, reason = "no sensor CSV files found"))

  # a file is "usable" if it has a datetime and the required sensors. When
  # required.sensors is NULL, any file with >=1 recognized sensor channel qualifies.
  .meetsRequirement <- function(sensors) {
    channels <- setdiff(sensors, c("date", "time", "datetime"))
    if (is.null(required.sensors)) length(channels) >= 1L
    else all(required.sensors %in% sensors)
  }

  # ---- probe each candidate (cheap: header only) ----
  # `.probeSensorCSV()` (R/utils-import.R) is shared with the format detector, so "a usable CATS file" has one
  # definition. Only `has_required` is added here: it depends on this call's `required.sensors`, which
  # detection deliberately never sees.
  probes <- lapply(files, function(f) {
    p <- .probeSensorCSV(f, active_mapping, active_mapping_norm, temp_blacklist_norm)
    if (is.null(p)) return(NULL)
    p$has_required <- .meetsRequirement(p$sensors)
    p
  })
  probes <- Filter(Negate(is.null), probes)
  if (!length(probes)) return(list(data = NULL, reason = "no CSV with recognizable sensor columns"))

  # ---- select the primary schema group (schema of the largest usable file) ----
  usable <- Filter(function(p) p$has_dt && p$has_required, probes)
  if (!length(usable)) {
    biggest <- probes[[which.max(vapply(probes, function(p) p$size, numeric(1)))]]
    miss <- if (!is.null(required.sensors)) setdiff(required.sensors, biggest$mapping$sensor_name_out) else character(0)
    reason <- if (length(miss)) paste0("missing required columns: ", paste(miss, collapse = ", "))
              else "no file with both a usable datetime and recognized sensor data"
    return(list(data = NULL, reason = reason))
  }
  primary <- usable[[which.max(vapply(usable, function(p) p$size, numeric(1)))]]
  group  <- Filter(function(p) identical(p$schema, primary$schema), usable)
  others <- Filter(function(p) !identical(p$schema, primary$schema), probes)

  # order the group largest-first (primary record dominates overlaps)
  group <- group[order(vapply(group, function(p) p$size, numeric(1)), decreasing = TRUE)]

  # ---- read & coverage-merge ----
  covered   <- list()   # list of c(start, end) epoch-second intervals already covered
  assembled <- list()
  clock_sources <- list()
  decisions <- list()
  oxygen_samples <- list()
  oxygen_offset <- 0L
  ceiia_files <- list()

  for (p in group) {
    fm <- p$mapping
    sel <- fm$colname_in_csv
    carries_oxygen <- any(p$sensors %in% .oxygenChannels())
    lite <- .isCEiiALiteOxygen(p$header)
    ceiia <- lite || ("Date" %in% p$header &&
                       (carries_oxygen || any(.normalizeHeader(c("Ax (g)", "Depth (m)")) %in% .normalizeHeader(p$header))))
    diagnostics <- if (carries_oxygen) .oxygenDiagnostics(p$header) else character(0)
    diagnostics <- diagnostics[!diagnostics %in% sel]
    sel <- c(sel, unname(diagnostics))
    cc <- stats::setNames(rep("numeric", length(sel)), sel)
    for (s in c("date", "time", "datetime")) {
      cn <- fm$colname_in_csv[fm$sensor_name_out == s]
      if (length(cn)) cc[cn] <- "character"
    }
    reading <- tryCatch(.readMappedSensorCSV(p$file, sel, cc, lite, carries_oxygen), error = function(e) e)
    if (inherits(reading, "error") && (lite || carries_oxygen)) {
      return(list(data = NULL, reason = paste0("could not read ", basename(p$file), ": ",
                                               conditionMessage(reading)), decisions = decisions))
    }
    d <- if (inherits(reading, "error")) NULL else reading$data
    if (is.null(d) || nrow(d) == 0) {
      decisions[[length(decisions) + 1]] <- list(file = p$file, total = 0L, kept = 0L, note = "empty/unreadable")
      next
    }
    data.table::setnames(d, old = fm$colname_in_csv, new = fm$sensor_name_out, skip_absent = TRUE)
    raw_clock <- if (carries_oxygen) d$datetime %||% paste(d$date, d$time) else NULL
    d <- tryCatch(.addDatetime(d, fm, timezone, ambiguous, ceiia = ceiia), error = function(e) e)
    if (inherits(d, "error"))
      return(list(data = NULL, reason = paste0("invalid timestamps in ", basename(p$file), ": ",
                                              conditionMessage(d)), decisions = decisions))
    clock <- attr(d, "nautilus.clock", exact = TRUE)
    data.table::setattr(d, "nautilus.clock", NULL)
    if (lite) {
      carries <- .repairCEiiACarries(d$datetime)
      data.table::set(d, j = "datetime", value = carries$datetime)
      ceiia_files[[length(ceiia_files) + 1L]] <- list(file = basename(p$file),
        recovered_csv_rows = reading$repaired, timestamp_carries = length(carries$repaired),
        other_backward_steps = carries$other)
    }
    if (carries_oxygen) {
      ox <- tryCatch(.collectOxygenSamples(d, fm, diagnostics, raw_clock, p$file, lite), error = function(e) e)
      if (inherits(ox, "error"))
        return(list(data = NULL, reason = paste0("invalid oxygen in ", basename(p$file), ": ",
                                                 conditionMessage(ox)), decisions = decisions))
      if (!is.null(ox)) {
        d[, oxygen_sample_index := NA_integer_]
        data.table::set(d, i = ox$rows, j = "oxygen_sample_index", value = oxygen_offset + seq_along(ox$rows))
        oxygen_offset <- oxygen_offset + length(ox$rows)
        oxygen_samples[[length(oxygen_samples) + 1L]] <- ox$data
      }
      if (length(diagnostics)) data.table::set(d, j = unname(diagnostics), value = NULL)
    }
    if (nrow(d) == 0) {
      decisions[[length(decisions) + 1]] <- list(file = p$file, total = 0L, kept = 0L, note = "no valid timestamps")
      next
    }
    data.table::setorder(d, datetime)
    ts <- as.numeric(d$datetime)
    keep <- rep(TRUE, length(ts))
    for (iv in covered) keep[ts >= iv[1] & ts <= iv[2]] <- FALSE
    total <- nrow(d)
    covered[[length(covered) + 1]] <- c(min(ts), max(ts))
    d_keep <- d[keep]
    if (nrow(d_keep) > 0) {
      assembled[[length(assembled) + 1]] <- d_keep
      clock_sources[[p$file]] <- clock
    }
    note <- if (nrow(d_keep) == 0) "dropped: fully overlapping"
            else if (nrow(d_keep) < total) "merged (partial overlap removed)"
            else "merged"
    decisions[[length(decisions) + 1]] <- list(file = p$file, total = total, kept = nrow(d_keep),
                                               start = min(d$datetime), end = max(d$datetime), note = note)
  }

  for (o in others) {
    decisions[[length(decisions) + 1]] <- list(file = o$file, total = NA_integer_, kept = 0L,
                                               note = "skipped: different schema/device")
  }

  if (!length(assembled)) return(list(data = NULL, reason = "no usable rows after assembly",
                                      decisions = decisions))

  out <- data.table::rbindlist(assembled, use.names = TRUE, fill = TRUE)
  data.table::setorder(out, datetime)
  dup <- duplicated(out$datetime)
  n_dup <- sum(dup)
  if (n_dup > 0) {
    ox_cols <- intersect(.oxygenChannels(), names(out))
    if (length(ox_cols)) {
      # For a timestamp shared with an IMU-only row, keep the row with the most valid optode data.
      score <- Reduce(`+`, lapply(ox_cols, function(ch) as.integer(is.finite(out[[ch]]))))
      out[, oxygen_merge_score := score]
      data.table::setorder(out, datetime, -oxygen_merge_score)
      out[, oxygen_merge_score := NULL]
      dup <- duplicated(out$datetime)
    }
    out <- out[!dup]
  }
  oxygen <- NULL
  export <- NULL
  if (length(oxygen_samples)) {
    samples <- data.table::rbindlist(oxygen_samples, use.names = TRUE, fill = TRUE)
    retained <- rep(FALSE, nrow(samples))
    retained[stats::na.omit(out$oxygen_sample_index)] <- TRUE
    samples[, retained_at_import := retained]
    data.table::setorder(samples, datetime)
    oxygen <- list(source = "logger optode", data = samples)
    if ("oxygen_sample_index" %in% names(out)) out[, oxygen_sample_index := NULL]
    export <- list(oxygen_observations = nrow(samples), oxygen_invalid = sum(samples$quality == "invalid"),
                   oxygen_flagged = sum(samples$quality == "flagged"), oxygen_overlap = sum(!retained))
  }
  if (length(ceiia_files)) export$ceiia_files <- ceiia_files

  source_zones <- unique(vapply(clock_sources, function(x) x$source_timezone, character(1)))
  clock <- list(mode = "raw_clock", source_timezone = source_zones,
                requested_timezone = timezone, display_timezone = .timeZoneSpec(timezone)$display, generated = FALSE,
                ambiguous = ambiguous,
                explicit_offsets = unique(unlist(lapply(clock_sources, `[[`, "explicit_offsets"))),
                sources = clock_sources)
  list(data = out, mapping = primary$mapping, primary_file = primary$file, clock = clock,
       decisions = decisions, n_files = length(group), n_excluded = length(others),
       duplicates_removed = n_dup, oxygen = oxygen, export = export)
}

#' Report per-file assembly decisions (level-2 detail).
#' @keywords internal
#' @noRd

.reportAssembly <- function(assembly, lvl = 1L) {
  if (lvl < 2L || is.null(assembly)) return(invisible(NULL))
  fmt <- function(n) if (is.na(n)) "-" else formatC(n, format = "d", big.mark = ",")
  for (f in assembly$export$ceiia_files) {
    if (f$recovered_csv_rows || f$timestamp_carries || f$other_backward_steps)
      .log_detail(lvl, sprintf("%s: %d recovered short rows, %d second carries repaired, %d other backward steps",
                                f$file, f$recovered_csv_rows, f$timestamp_carries, f$other_backward_steps))
  }
  if (length(assembly$decisions) > 1 || assembly$n_excluded > 0) {
    head <- sprintf("assembled %d CSV file(s)", assembly$n_files)
    if (assembly$n_excluded > 0) head <- paste0(head, sprintf(" (%d skipped: other schema)", assembly$n_excluded))
    .log_detail(lvl, head)
    # individual files listed as indented, no-symbol sub-lines under the "assembled ..." parent.
    # When a whole file is discarded (kept == 0) the row count is redundant, so show only the reason.
    sub <- vapply(assembly$decisions, function(d) {
      if (!is.na(d$kept) && d$kept == 0 && !is.null(d$note)) {
        paste0(basename(d$file), ": ", d$note)
      } else {
        paste0(basename(d$file), ": ", fmt(d$kept), " rows", if (!is.null(d$note)) paste0(", ", d$note) else "")
      }
    }, character(1))
    if (assembly$duplicates_removed > 0)
      sub <- c(sub, paste0(fmt(assembly$duplicates_removed), " duplicate timestamps removed"))
    if (length(sub)) cli::cli_bullets(stats::setNames(sub, rep(" ", length(sub))))
  }
  invisible(NULL)
}

# CEiiA oxygen CSV and clock helpers ----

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

################################################################################
# Internal helpers for sidecar ingestion #######################################
################################################################################

#' Parse a comma-separated numeric list (e.g. "-37.8, -1") into a numeric vector
#' @keywords internal
#' @noRd

.parseNumList <- function(s) {
  if (length(s) != 1 || is.na(s) || !nzchar(trimws(s))) return(numeric(0))
  suppressWarnings(as.numeric(trimws(strsplit(s, ",")[[1]])))
}

#' Parse one CATS `[logging]` timestamp
#'
#' Recognises only the unambiguous UTC/GMT labels. Unknown labels and malformed values are preserved as
#' raw provenance but are not guessed into an instant or UTC offset.
#' @keywords internal
#' @noRd

.parseCATSLoggingTime <- function(x) {
  missing_time <- as.POSIXct(NA_real_, origin = "1970-01-01", tz = "UTC")
  out <- list(raw = x, datetime = missing_time, timezone_label = NA_character_, utc_offset = NA_real_)
  if (length(x) != 1L || is.na(x) || !nzchar(trimws(x))) return(out)

  match <- regmatches(x, regexec("^\\s*(.*?)\\s*\\(([^()]*)\\)\\s*$", x))[[1]]
  if (length(match) != 3L) return(out)
  clock <- trimws(match[2])
  label <- toupper(trimws(match[3]))
  out$timezone_label <- label
  if (!label %in% c("UTC", "GMT")) return(out)

  out$timezone_label <- "UTC"
  out$utc_offset <- 0
  parsed <- suppressWarnings(as.POSIXct(clock, format = "%d.%m.%Y %H:%M:%OS", tz = "UTC"))
  if (length(parsed) == 1L) out$datetime <- parsed
  out
}

#' Parse a CATS mini-diary `.txt` sidecar
#'
#' Reads the INI-style device/logging/calibration file written alongside CATS multisensor CSVs. Returns
#' NULL if the file is not a CATS sidecar (e.g. a Wildlife Computers `version.txt`/`sources.txt`). A
#' `[device]` section plus either `[logging]` or `[activated sensors]` is required. Channels are identified
#' by their `NN_name`
#' (not the numeric index, which is not stable across firmwares). Magnetometer
#' ASA coefficients of `0/0/0` are treated as unset (NA).
#' @keywords internal
#' @noRd

.parseCATSDiaryTxt <- function(path) {
  lines <- tryCatch(readLines(path, warn = FALSE), error = function(e) NULL)
  if (is.null(lines) || !length(lines)) return(NULL)
  lines <- .toUTF8(lines)
  lines <- trimws(gsub("\r", "", lines))
  low <- tolower(lines)

  # must look like a CATS sidecar rather than an unrelated text file
  if (!any(low == "[device]") ||
      !any(low %in% c("[logging]", "[activated sensors]"))) return(NULL)

  is_header <- grepl("^\\[", lines)
  section_range <- function(name) {
    start <- which(low == name)[1]
    if (is.na(start)) return(integer(0))
    after <- which(is_header & seq_along(lines) > start)
    end <- if (length(after)) after[1] - 1L else length(lines)
    start:end
  }
  kv <- function(rng, key) {
    pat <- paste0("^", key, "\\s*=\\s*")
    hit <- grep(pat, lines[rng], ignore.case = TRUE, value = TRUE)
    if (!length(hit)) return(NA_character_)
    trimws(sub(pat, "", hit[1], ignore.case = TRUE))
  }

  # --- device block ---
  dev <- section_range("[device]")
  device <- list(sn = kv(dev, "sn"), id = kv(dev, "id"),
                 utc_offset = suppressWarnings(as.numeric(kv(dev, "utc_offset"))))

  # --- sensor logging block ---
  log_rng <- section_range("[logging]")
  logging <- NULL
  if (length(log_rng)) {
    first <- .parseCATSLoggingTime(kv(log_rng, "first_entry"))
    last  <- .parseCATSLoggingTime(kv(log_rng, "last_entry"))
    labels <- unique(stats::na.omit(c(first$timezone_label, last$timezone_label)))
    raw_entries <- c(first$raw, last$raw)
    present <- !is.na(raw_entries) & nzchar(trimws(raw_entries))
    entry_offsets <- c(first$utc_offset, last$utc_offset)
    offsets <- unique(stats::na.omit(entry_offsets))
    logging_offset <- if (any(present) && all(is.finite(entry_offsets[present])) &&
                              length(offsets) == 1L) offsets else NA_real_
    logging <- list(
      first_entry = first$datetime,
      last_entry = last$datetime,
      first_entry_raw = first$raw,
      last_entry_raw = last$raw,
      timezone_label = if (length(labels) == 1L) labels else NA_character_,
      utc_offset = logging_offset
    )
  }

  # --- activated sensors block ---
  as_rng <- section_range("[activated sensors]")
  name_lines <- grep("^[0-9]{2}_name\\s*=", lines[as_rng], value = TRUE)
  cal <- list()
  for (nl in name_lines) {
    nn <- sub("_name.*", "", nl)
    nm <- tolower(trimws(sub("^[0-9]{2}_name\\s*=\\s*", "", nl)))
    chan <- if (grepl("acceleromet", nm)) "accel"
            else if (grepl("gyroscop", nm)) "gyro"
            else if (grepl("magnetomet", nm)) "mag"
            else if (grepl("^depth", nm)) "depth"
            else if (grepl("temperature \\(depth\\)", nm)) "temp"
            else NA_character_
    if (is.na(chan)) next
    entry <- list(offset = .parseNumList(kv(as_rng, paste0(nn, "_offset"))),
                  factor = .parseNumList(kv(as_rng, paste0(nn, "_factor"))))
    if (chan == "mag") {
      coef <- kv(as_rng, paste0(nn, "_coefficient"))
      if (!is.na(coef)) {
        asa <- suppressWarnings(as.numeric(regmatches(coef, gregexpr("[-0-9.]+", coef))[[1]]))
        if (length(asa) && all(asa == 0, na.rm = TRUE)) asa <- NA_real_  # 0/0/0 = unset
        entry$asa <- asa
      }
    }
    cal[[chan]] <- entry
  }
  list(source = path, source_type = "cats_diary_txt",
       device = device, logging = logging, sample_rate = NA_real_,
       calibration = if (length(cal)) cal else NULL)
}

#' Parse a CATS camera `_resume.json` sidecar (metadata only; no calibration)
#'
#' Extracts the sample rate via a lightweight regex (avoids a JSON dependency).
#' Camera resume files do not carry accelerometer/magnetometer/depth calibration
#' constants, so `calibration` is NULL.
#' @keywords internal
#' @noRd

.parseCATSResumeJson <- function(path) {
  lines <- tryCatch(readLines(path, warn = FALSE), error = function(e) NULL)
  if (is.null(lines)) return(NULL)
  txt <- paste(.toUTF8(lines), collapse = " ")
  sr <- NA_real_
  m <- regmatches(txt, regexpr('"[0-9.]*sampleRate"\\s*:\\s*[0-9.]+', txt, ignore.case = TRUE))
  if (length(m)) sr <- suppressWarnings(as.numeric(sub('.*:\\s*', '', m)))
  list(source = path, source_type = "cats_resume_json",
       device = list(), logging = NULL, sample_rate = sr, calibration = NULL)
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

#' Read the sidecar paired with a sensor CSV
#'
#' Looks for a sibling `<basename>.txt` (CATS mini-diary metadata) and, failing
#' that, a `<basename>_resume.json` (CATS camera metadata) or a CEiiA `_resume.csv`. Returns NULL when no
#' valid sidecar is found.
#' @keywords internal
#' @noRd

.readSidecar <- function(csv_path) {
  base <- sub("\\.csv$", "", csv_path, ignore.case = TRUE)
  txt  <- paste0(base, ".txt")
  json <- paste0(base, "_resume.json")
  csv  <- paste0(base, "_resume.csv")
  if (file.exists(txt)) {
    cal <- .parseCATSDiaryTxt(txt)
    if (!is.null(cal)) return(cal)
  }
  if (file.exists(json)) return(.parseCATSResumeJson(json))
  if (file.exists(csv)) return(.readCEiiAResume(csv))
  NULL
}

#' Report an ingested sidecar at detailed verbosity
#'
#' Values are retained for provenance but not printed or re-applied during import.
#' @keywords internal
#' @noRd

.reportSidecar <- function(sidecar, lvl = 1L) {
  if (lvl < 2L) return(invisible(NULL))
  if (is.null(sidecar)) { .log_detail(lvl, "no sidecar found"); return(invisible(NULL)) }
  # Confirm the source without reciting constants that the exporter has already applied. Clock findings
  # are reported separately because they are actionable rather than provenance noise.
  .log_detail(lvl, "sidecar: ", basename(sidecar$source))
  invisible(NULL)
}


#######################################################################################################
#######################################################################################################
#######################################################################################################
