# Wildlife Computers discovery and location reconciliation. Every file path in a
# candidate belongs to one directory. Only the selected directory supplies streams.

.wcTime <- function(x) {
  parts <- strsplit(trimws(as.character(ifelse(is.na(x), "", x))), "[[:space:]]+")
  time <- vapply(parts, function(p) if (length(p) == 2L) p[1L] else NA_character_, "")
  date <- vapply(parts, function(p) if (length(p) == 2L) p[2L] else NA_character_, "")
  month <- match(tolower(substr(date, 4L, 6L)), tolower(month.abb))
  text <- sprintf("%s-%02d-%s %s", substr(date, 8L, 11L), month, substr(date, 1L, 2L), time)
  ok <- grepl("^\\d{2}-[A-Za-z]{3}-\\d{4}$", date) &
    grepl("^(0[0-9]|1[0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]+)?$", time)
  text[!ok | is.na(month)] <- NA_character_
  as.POSIXct(text, format = "%Y-%m-%d %H:%M:%OS", tz = "UTC")
}

.wcReadFixFile <- function(file, fast) {
  lines <- tryCatch(readLines(file, n = 30L, warn = FALSE), error = function(e) character())
  signature <- if (fast) {
    '^"?Name"?\\s*,\\s*"?Day"?\\s*,\\s*"?Time"?\\s*,'
  } else {
    '(^|,)\\s*"?Date"?\\s*(,|$)'
  }
  header <- grep(signature, sub("^\ufeff", "", lines), ignore.case = TRUE)[1L]
  d <- if (is.na(header)) NULL else
    tryCatch(data.table::fread(file, skip = header - 1L, header = TRUE,
                               colClasses = "character", showProgress = FALSE),
             error = function(e) NULL)
  if (is.null(d)) return(list(file = file, malformed = !isTRUE(file.size(file) == 0), rows = 0L))
  columns <- tolower(trimws(names(d)))
  data.table::setnames(d, make.unique(columns))
  required <- if (fast) c("day", "time") else c("date", "latitude", "longitude")
  if (!all(required %in% names(d))) return(list(file = file, malformed = TRUE, rows = nrow(d)))
  field <- function(name) {
    value <- trimws(d[[name]] %||% rep(NA_character_, nrow(d)))
    value[value %in% ""] <- NA_character_
    value
  }
  num <- function(name) .asNumericSafe(field(name))

  lat <- num("latitude"); lon <- num("longitude")
  coords <- is.finite(lat) & is.finite(lon) & abs(lat) <= 90 & abs(lon) <= 180
  utc_na <- rep(.POSIXct(NA_real_, "UTC"), nrow(d))
  capture <- utc_na
  datetime <- solution <- .wcTime(field("date"))
  offset <- error <- residual <- recorded <- discarded <- rep(NA_real_, nrow(d))
  quality <- field("quality")
  type <- trimws(field("type"))
  type[tolower(type) %in% c("fastgps", "fastloc", "fastloc-gps")] <- "FastGPS"
  type[tolower(type) %in% "argos"] <- "Argos"
  basis <- rep("legacy_wc", nrow(d))
  timing_ok <- rep(TRUE, nrow(d))
  raw <- NULL
  if (fast) {
    capture <- .wcTime(paste(field("time"), field("day")))
    offset <- num("time offset")
    has_offset <- is.finite(offset) | is.na(field("time offset")) | !nzchar(trimws(field("time offset")))
    error <- num("time error")
    solution <- capture + ifelse(is.finite(offset), offset, 0) + error
    solution[!has_offset | !is.finite(error)] <- NA
    raw <- .wcFastlocRaw(d, columns, capture, offset,
                        capture + ifelse(is.na(field("time offset")), 0, offset),
                        solution, field("count"), num("range bits"))
    datetime <- solution
    datetime[is.na(datetime)] <- capture[is.na(datetime)]
    residual <- num("residual")
    recorded <- num("satellites")
    discarded <- num("bad sats")
    type <- rep("FastGPS", nrow(d))
    # Keep dubious timestamps for inspection. Ten seconds is a clock-review
    # trigger for sensor anchoring. It does not remove a fix from position QC.
    timing_ok <- !is.na(solution) & abs(error) <= 10
    basis <- ifelse(is.na(solution), "capture", "solution_utc")
  }
  used <- if (fast) {
    ifelse(is.finite(recorded) & is.finite(discarded) & discarded >= 0 & discarded <= recorded,
           recorded - discarded, NA_real_)
  } else ifelse(type %in% "FastGPS", num("quality"), NA_real_)
  if (fast) quality <- as.character(used)
  keep <- !is.na(datetime) & coords & !tolower(type) %in% "user"
  pos <- data.table::data.table(datetime, type, lon, lat, quality, capture_datetime = capture,
                                solution_datetime = solution, time_offset_s = offset, time_error_s = error,
                                residual, satellites_recorded = recorded, bad_sats = discarded,
                                satellites_used = used, clock_basis = basis, timing_eligible = timing_ok,
                                source_file = rep(file, nrow(d)))[keep]
  if (!is.null(raw)) pos$snapshot_id <- raw$ids[keep]
  pos <- unique(pos)
  data.table::setorderv(pos, "datetime")
  values <- function(x) unique(x[!is.na(x) & nzchar(x)])
  list(file = file, malformed = FALSE, rows = nrow(d), positions = pos,
       ids = values(field(if (fast) "name" else "deployid")),
       ptt = values(c(field("ptt"), if (fast) field("name")[grepl("^[0-9]+$", field("name"))])),
       rejected = sum(!keep & !tolower(type) %in% "user" &
                        (!is.na(field("latitude")) | !is.na(field("longitude")))),
       raw = raw)
}

# Fastloc snapshot parsing and capture linkage ----

# Parse the repeated satellite fields from the same table used to import WC
# positions. Snapshot IDs are local to the selected export on the tag.
.wcFastlocRaw <- function(d, columns, capture, offset, clock_input, wc_time, count, bits) {
  groups <- which(columns == "id")
  if (!nrow(d) || !length(groups)) return(NULL)
  ends <- c(groups[-1L] - 1L, length(columns))
  measurements <- data.table::rbindlist(Map(function(first, last) {
    segment <- seq.int(first, last)
    field <- function(name) {
      column <- match(name, columns[segment])
      if (is.na(column)) return(rep(NA_real_, nrow(d)))
      .asNumericSafe(d[[segment[column]]])
    }
    if (!"range" %in% columns[segment]) return(NULL)
    prn <- field("id")
    rows <- which(is.finite(prn) & prn > 0 & prn == trunc(prn))
    data.table::data.table(snapshot_id = rows, prn = prn[rows], range = field("range")[rows],
                           signal = field("signal")[rows], doppler = field("doppler")[rows], cnr = field("cnr")[rows])
  }, groups, ends))
  if (!nrow(measurements)) return(NULL)
  ids <- seq_len(nrow(d))
  snapshots <- data.table::data.table(snapshot_id = ids, capture_datetime = capture,
    capture_count = count, time_offset_s = offset, clock_input = clock_input, range_bits = bits,
    ambiguous = FALSE)

  # A repeated capture with identical observations keeps one ID. Conflicting
  # rows keep their measurements but are flagged for review before solving.
  identity <- data.table::data.table(capture, count)
  duplicates <- which(!is.na(capture) & (duplicated(identity) | duplicated(identity, fromLast = TRUE)))
  if (length(duplicates)) {
    keys <- paste(sprintf("%.9f", as.numeric(capture)), count)
    group <- match(keys, keys)
    sats <- split(measurements, measurements$snapshot_id)
    for (rows in split(duplicates, group[duplicates])) {
      first <- rows[1L]
      sat_fields <- setdiff(names(measurements), "snapshot_id")
      same <- vapply(rows, function(i) {
        a <- sats[[as.character(first)]]
        b <- sats[[as.character(i)]]
        identical(bits[i], bits[first]) && identical(clock_input[i], clock_input[first]) &&
          ((is.null(a) && is.null(b)) || (!is.null(a) && !is.null(b) &&
            data.table::fsetequal(a[, sat_fields, with = FALSE], b[, sat_fields, with = FALSE])))
      }, logical(1L))
      if (all(same)) {
        ids[rows] <- first
        times <- unique(wc_time[rows][!is.na(wc_time[rows])])
        wc_time[first] <- if (length(times) == 1L) times else .POSIXct(NA_real_, "UTC")
      } else {
        snapshots$ambiguous[rows] <- TRUE
      }
    }
  }
  keep <- which(ids == seq_along(ids))
  measurements <- measurements[measurements$snapshot_id %in% keep, ]
  data.table::setkeyv(measurements, "snapshot_id")
  list(snapshots = snapshots[keep, ], measurements = measurements,
       ids = ids, wc_time = wc_time[keep])
}

# Only a Locations fix from the same run with a uniquely corroborated WC clock
# may take a capture ID. Plausible but uncertain matches are kept for review.
.wcLinkFastloc <- function(raw, positions, locations_file) {
  snapshots <- data.table::copy(raw$snapshots)
  if (is.null(positions$snapshot_id)) data.table::set(positions, j = "snapshot_id", value = rep(NA_integer_, nrow(positions)))
  if (!nrow(positions) || is.null(locations_file)) return(snapshots)
  fallback <- which(positions$type %in% "FastGPS" & is.na(positions$snapshot_id) &
                      positions$source_file %in% locations_file)
  if (!length(fallback)) return(snapshots)
  eligible <- which(!snapshots$snapshot_id %in% positions$snapshot_id & !snapshots$ambiguous)
  if (!length(eligible)) return(snapshots)
  time <- as.numeric(positions$datetime[fallback])
  hits <- lapply(eligible, function(i) which(abs(as.numeric(raw$wc_time[i]) - time) <= 0.051))
  count <- tabulate(as.integer(unlist(hits)), nbins = length(time))
  for (j in seq_along(eligible)) {
    i <- eligible[j]
    hit <- hits[[j]]
    if (length(hit) == 1L && count[hit] == 1L) {
      data.table::set(positions, fallback[hit], "snapshot_id", snapshots$snapshot_id[i])
    } else if (length(hit) || (is.na(raw$wc_time[i]) &&
               any(abs(as.numeric(snapshots$clock_input[i]) - time) <= .fastlocMaxClockWindow + 0.051,
                   na.rm = TRUE))) {
      snapshots$ambiguous[i] <- TRUE
    }
  }
  snapshots
}


# Export inventory and run selection ----

.wcManifest <- function(path) {
  if (is.na(path)) return(list(time = NA_real_, label = NA_character_, file = NA_character_))
  lines <- tryCatch(readLines(path, n = 25L, warn = FALSE), error = function(e) character())
  hit <- grep("process(ed|ing) (on|at|completed|time|timestamp)|last updated", lines, ignore.case = TRUE)
  for (i in hit) {
    stamp <- regmatches(lines[i], regexpr("[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}", lines[i]))
    if (length(stamp)) {
      ts <- as.numeric(as.POSIXct(sub("T", " ", stamp), format = "%Y-%m-%d %H:%M:%S", tz = "UTC"))
      if (is.finite(ts)) return(list(time = ts, label = if (grepl("last updated", lines[i], ignore.case = TRUE))
        "WC manifest last update" else "WC processing timestamp", file = path))
    }
  }
  list(time = NA_real_, label = NA_character_, file = path)
}

.wcCompareRuns <- function(a, b) {
  by_number <- if (identical(a$series, b$series) && is.finite(a$number) && is.finite(b$number))
    sign(a$number - b$number) else 0
  by_time <- if (identical(a$manifest$label, b$manifest$label) &&
                 is.finite(a$manifest$time) && is.finite(b$manifest$time))
    sign(a$manifest$time - b$manifest$time) else 0
  if (by_number != 0 && by_time != 0 && by_number != by_time) return(0)
  if (by_time != 0) by_time else by_number
}

.wcLatest <- function(runs) {
  if (length(runs) < 2L) return(seq_along(runs))
  wins <- vapply(seq_along(runs), function(i) {
    all(vapply(runs[-i], function(b) .wcCompareRuns(runs[[i]], b) > 0, logical(1)))
  }, logical(1))
  which(wins)
}

.wcSamePositions <- function(a, b) {
  cols <- setdiff(names(a), c("source_file", "snapshot_id"))
  !is.null(a) && !is.null(b) && nrow(a) == nrow(b) && nrow(a) > 0L &&
    data.table::fsetequal(a[, cols, with = FALSE], b[, cols, with = FALSE])
}

.wcSameFixFile <- function(a, b) {
  empty <- function(x) is.null(x$positions) || !nrow(x$positions)
  same_positions <- (empty(a) && empty(b)) || .wcSamePositions(a$positions, b$positions)
  same_positions && identical(as.list(a$raw$snapshots), as.list(b$raw$snapshots)) &&
    identical(as.list(a$raw$measurements), as.list(b$raw$measurements)) && identical(a$raw$wc_time, b$raw$wc_time)
}

# Equivalent solutions can share one place in the ranking. Keep the candidate
# with newer evidence within an equivalence group whenever it can be ordered.
.wcCollapseCopies <- function(x, equivalent, run, choose_copy = function(group) 1L) {
  groups <- list()
  for (candidate in x) {
    match <- which(vapply(groups, function(g) {
      all(vapply(g, equivalent, logical(1), b = candidate))
    }, logical(1)))
    if (length(match)) groups[[match[1L]]] <- c(groups[[match[1L]]], list(candidate))
    else groups[[length(groups) + 1L]] <- list(candidate)
  }
  lapply(groups, function(group) {
    latest <- .wcLatest(lapply(group, run))
    group[[if (length(latest)) latest else choose_copy(group)]]
  })
}

.wcSameRunOutput <- function(a, b) {
  .wcSameFixFile(a$fast, b$fast) && .wcSameFixFile(a$loc, b$loc)
}

.wcRunPriority <- function(run) {
  if (is.null(run)) return(0L)
  if (run$nfast > 0L) return(3L)
  if (run$npositions > 0L) return(2L)
  if (run$snapshot_rows > 0L) return(1L)
  0L
}

.wcRunLabel <- function(run) {
  files <- paste(basename(run$members), collapse = " + ")
  manifest <- run$manifest
  stamp <- if (is.finite(manifest$time)) paste0(manifest$label, " ",
    format(.POSIXct(manifest$time, "UTC"), "%Y-%m-%d %H:%M:%S", tz = "UTC"), " UTC")
  detail <- c(stamp, if (is.finite(run$number)) paste("run", run$number),
              if (!run$nfast) "zero usable Fastloc fixes",
              if (identical(run$in_window, 0L) && run$nfast > 0L) "zero fixes in the deployment window")
  if (length(detail)) paste0(files, " (", paste(detail, collapse = ", "), ")") else files
}

.wcMergePositions <- function(fast, loc, other = NULL) {
  gps <- if (is.null(loc)) fast[0] else loc[loc$type %in% "FastGPS", ]
  rest <- if (is.null(loc)) fast[0] else loc[!loc$type %in% "FastGPS", ]
  conflicts <- 0L
  unpaired <- FALSE
  files <- character()
  if (nrow(gps)) {
    t <- as.numeric(gps$datetime)
    ft <- as.numeric(fast$datetime)
    lo <- findInterval(ft - 0.051, t, left.open = TRUE) + 1L
    hi <- findInterval(ft + 0.051, t)
    near <- Map(function(l, h) if (l <= h) seq.int(l, h) else integer(), lo, hi)
    close <- function(i, rows) {
      rows[abs(gps$lat[rows] - fast$lat[i]) <= 0.000052 & abs(gps$lon[rows] - fast$lon[i]) <= 0.000052]
    }
    hits <- Map(close, seq_len(nrow(fast)), near)
    counts <- tabulate(unlist(hits), nbins = nrow(gps))
    paired <- vapply(hits, function(h) length(h) == 1L && counts[h] == 1L, logical(1))
    match <- as.integer(unlist(hits[paired]))
    fast$datetime[paired] <- fast$solution_datetime[paired] <- gps$datetime[match]
    fast$clock_basis[paired] <- "solution_utc"
    files <- unique(gps$source_file[match])
    missing <- !is.finite(fast$satellites_used[paired])
    fast$satellites_used[which(paired)[missing]] <- gps$satellites_used[match[missing]]
    fast$quality[which(paired)[missing]] <- gps$quality[match[missing]]

    suspect <- lapply(which(!paired), function(i) {
      union(near[[i]], if (is.na(fast$solution_datetime[i])) close(i, seq_len(nrow(gps))))
    })
    conflicts <- sum(lengths(suspect) > 0L)
    # A filename can be reused after a partial re-export. Without even one
    # corroborating row, do not add Fastloc fixes from the Locations export.
    unpaired <- !any(paired)
    remains <- if (unpaired) integer() else setdiff(seq_len(nrow(gps)), c(match, unlist(suspect)))
    gps <- gps[remains, ]
    gps$clock_basis <- rep("solution_utc", nrow(gps))
    # A Locations-only match has no raw capture to map through the archive lag.
    gps$timing_eligible <- rep(FALSE, nrow(gps))
  }
  data <- data.table::rbindlist(list(fast, gps, rest, other), use.names = TRUE, fill = TRUE)
  data <- unique(data, by = intersect(c("datetime", "type", "lon", "lat", "snapshot_id"), names(data)))
  data.table::setorderv(data, "datetime")
  list(data = data, conflicts = conflicts, paired_files = files, unpaired = unpaired)
}

.wcInventory <- function(folder, id, roster, ptt, start, end) {
  # Verify resolved paths too. A symlink to a different export directory must
  # not turn a single-folder selection into a cross-folder import.
  files <- list.files(folder, pattern = "(Locations|FastGPS|Archive|Summary)\\.csv$|version\\.txt$|\\.wch$",
                      full.names = TRUE, ignore.case = TRUE)
  files <- files[!dir.exists(files) & file.exists(files)]
  files <- files[dirname(normalizePath(files, winslash = "/", mustWork = FALSE)) == normalizePath(folder, winslash = "/")]
  names_lower <- tolower(basename(files))
  location <- grepl("locations\\.csv$", names_lower)
  fastgps <- grepl("fastgps\\.csv$", names_lower)
  archive <- files[grepl("archive\\.csv$", names_lower)]
  # A non-WC sensor export can also have an Archive suffix.
  if (!any(location | fastgps)) {
    archive <- archive[vapply(archive, function(path) {
      hdr <- tryCatch(names(data.table::fread(path, nrows = 0L, showProgress = FALSE)), error = function(e) NULL)
      "Time" %in% hdr && any(c("Dry", "Depth") %in% hdr)
    }, logical(1))]
  }
  paths <- files[location | fastgps]
  if (!length(paths) && !length(archive)) return(NULL)
  stems <- sub("[-_]?(locations|fastgps)\\.csv$", "", tolower(basename(paths)))
  stems[!nzchar(stems)] <- "out"
  groups <- split(seq_along(paths), stems)
  if (!length(groups)) groups <- list(archive = integer())
  serial_paths <- files[grepl("\\.wch$", names_lower)]
  serials <- unique(sub("^.*_", "", sub("\\.wch$", "", basename(serial_paths), ignore.case = TRUE)))
  serial <- if (length(serials) == 1L) serials else NA_character_
  warnings <- character()
  runs <- lapply(names(groups), function(stem) {
    group <- groups[[stem]]
    members <- paths[group]
    is_fast <- grepl("fastgps\\.csv$", tolower(members))
    parsed <- Map(.wcReadFixFile, members, is_fast)
    series <- sub("-[0-9]+$", "", stem)
    number <- if (identical(series, stem)) NA_real_ else as.numeric(sub("^.*-", "", stem))
    ids <- tolower(unlist(lapply(parsed, function(x) x$ids)))
    ptts <- unique(as.character(unlist(lapply(parsed, function(x) x$ptt))))
    belongs <- tolower(id) %in% c(series, ids)
    wrong_id <- any(c(series, ids) %in% tolower(setdiff(roster, id)))
    wrong_ptt <- length(ptts) > 1L || (length(ptt) && !is.na(ptt[1L]) &&
                  length(ptts) && !identical(as.character(ptt[1L]), ptts))
    # If two apparent file aliases exist for one role in the same stem, only
    # accept interchangeable contents. Sort order is never a processing rule.
    choose_role <- function(which_files) {
      options <- parsed[which_files]
      usable <- Filter(function(x) (nrow(x$positions) %||% 0L) > 0L, options)
      if (!length(usable)) usable <- Filter(function(x) !is.null(x$raw), options)
      if (length(usable)) options <- usable
      if (length(usable) > 1L) {
        same <- vapply(options[-1L], function(x) .wcSameFixFile(options[[1L]], x), logical(1))
        if (!all(same)) return(NULL)
      }
      if (length(options)) options[[1L]] else NULL
    }
    fast <- choose_role(is_fast); loc <- choose_role(!is_fast)
    raw_only <- stem == "out" && (nrow(loc$positions) %||% 0L) == 0L
    count_type <- function(x) sum(x$positions$type %in% "FastGPS")
    fix_times <- c(as.numeric(fast$positions$datetime), as.numeric(loc$positions$datetime[loc$positions$type %in% "FastGPS"]))
    in_window <- if (!is.finite(start) || !is.finite(end)) NA_integer_ else
      sum(fix_times >= start & fix_times <= end)
    list(stem = stem, series = series, number = number, members = members, ptt = ptts,
         belongs = belongs, rejected_identity = wrong_id || wrong_ptt, raw_only = raw_only,
         nfast = count_type(fast) + count_type(loc), in_window = in_window,
         npositions = sum(c(nrow(fast$positions), nrow(loc$positions))),
         fast = fast, loc = loc, snapshot_rows = nrow(fast$raw$snapshots) %||% 0L,
         invalid = sum(vapply(parsed, function(x) x$rejected %||% 0L, integer(1))),
         malformed = members[vapply(parsed, function(x) isTRUE(x$malformed), logical(1))],
         role_conflict = (sum(is_fast) > 1L && is.null(fast)) || (sum(!is_fast) > 1L && is.null(loc)),
         manifest = .wcManifest(files[match(paste0(stem, "-version.txt"), names_lower)]))
  })
  accepted <- Filter(function(r) !r$rejected_identity, runs)
  if (!length(accepted)) return(list(folder = folder, rejected = TRUE, runs = runs))
  if (any(vapply(accepted, function(r) r$belongs && r$nfast > 0L, logical(1)))) {
    is_other <- function(r) !r$belongs && length(r$ptt) &&
      any(vapply(accepted, function(x) x$belongs && length(x$ptt) && !identical(x$ptt, r$ptt), logical(1)))
    accepted <- Filter(function(r) !is_other(r), accepted)
  }
  solved <- Filter(function(r) r$nfast > 0L, accepted)
  usable <- solved
  if (any(vapply(usable, function(r) isTRUE(r$in_window > 0L), logical(1))))
    usable <- Filter(function(r) isTRUE(r$in_window > 0L), usable)
  if (!length(usable)) usable <- Filter(function(r) r$npositions > 0L, accepted)
  if (!length(usable)) usable <- Filter(function(r) r$snapshot_rows > 0L, accepted)
  # Numeric file suffixes from different devices cannot order those devices.
  ptts <- unique(unlist(lapply(usable, function(r) r$ptt)))
  distinct <- .wcCollapseCopies(usable, .wcSameRunOutput, identity)
  pick <- if (length(ptts) > 1L) integer() else .wcLatest(distinct)
  run <- if (length(pick)) distinct[[pick]] else NULL
  label_runs <- function(rs) paste(vapply(rs, .wcRunLabel, ""), collapse = "; ")
  if (length(usable) > 1L && !length(pick)) {
    warnings <- c(warnings, paste("could not order WC runs", label_runs(usable)))
  } else if (length(pick)) {
    skipped <- Filter(function(r) (r$npositions > 0L || !r$raw_only || .wcRunPriority(run) == 1L) &&
      r$stem != run$stem && !.wcSameRunOutput(run, r), accepted)
    if (length(skipped)) warnings <- c(warnings, sprintf("selected WC run %s, skipped %s",
                                                        label_runs(list(run)), label_runs(skipped)))
  }
  bad_files <- unique(unlist(lapply(accepted, function(r) r$malformed)))
  if (length(bad_files)) warnings <- c(warnings, paste("unreadable WC export(s)", paste(basename(bad_files), collapse = ", ")))
  if (any(vapply(accepted, function(r) r$role_conflict, logical(1))))
    warnings <- c(warnings, "conflicting WC files with the same run stem")
  same_stem <- if (is.null(run)) logical(length(archive)) else
    sub("[-_]?archive\\.csv$", "", tolower(basename(archive))) == run$stem
  generic <- tolower(basename(archive)) == "out-archive.csv"
  archive_options <- if (any(same_stem)) archive[same_stem] else if (any(generic)) archive[generic] else archive
  if (length(archive_options) > 1L) warnings <- c(warnings, "multiple WC archives without a unique match")
  chosen_archive <- if (length(archive_options) == 1L) archive_options else NA_character_
  list(folder = folder, rejected = FALSE, run = run, runs = accepted, archive = chosen_archive,
       ambiguous = if (is.null(run)) distinct else list(),
       summary = files[grepl("summary\\.csv$", names_lower)],
       serial = serial, ptt = if (!is.null(run) && length(run$ptt)) run$ptt else
         unique(unlist(lapply(accepted, function(r) r$ptt))),
       warnings = warnings)
}

.resolveWCFolders <- function(deployment, subdir, id, roster, ptt = NULL, start = NA_real_, end = NA_real_) {
  folders <- if (is.null(subdir)) list.dirs(deployment, full.names = TRUE, recursive = FALSE) else
    file.path(deployment, subdir)
  folders <- folders[dir.exists(folders)]
  folders <- folders[!duplicated(normalizePath(folders))]
  inventory <- Filter(Negate(is.null), lapply(folders, .wcInventory, id = id, roster = roster,
                                            ptt = ptt, start = start, end = end))
  if (!length(inventory)) return(NULL)
  eligible <- Filter(function(x) !x$rejected, inventory)
  priority <- vapply(eligible, function(x) .wcRunPriority(x$run), integer(1L))
  highest <- max(c(0L, priority))
  active <- eligible[highest > 0L & priority == highest]
  if (highest == 3L && any(vapply(active, function(x) isTRUE(x$run$in_window > 0L), logical(1))))
    active <- Filter(function(x) isTRUE(x$run$in_window > 0L), active)
  pick <- integer()
  if (length(active)) {
    devices <- unique(unlist(lapply(active, function(x) x$ptt)))
    serials <- unique(stats::na.omit(vapply(active, function(x) x$serial, "")))
    if (length(devices) <= 1L && length(serials) <= 1L) {
      archive_equal <- function(a, b) {
        anyNA(c(a, b)) || identical(unname(tools::md5sum(a)), unname(tools::md5sum(b)))
      }
      active <- .wcCollapseCopies(active, function(a, b) {
        .wcSameRunOutput(a$run, b$run) && archive_equal(a$archive, b$archive)
      }, function(x) x$run, function(group) {
        has_archive <- which(!is.na(vapply(group, function(x) x$archive, "")))
        if (length(has_archive)) has_archive[1L] else 1L
      })
      pick <- .wcLatest(lapply(active, function(x) x$run))
      unresolved <- unlist(lapply(eligible, function(x) x$ambiguous), recursive = FALSE)
      unresolved <- Filter(function(r) .wcRunPriority(r) >= highest, unresolved)
      if (length(pick) && length(unresolved) && !all(vapply(unresolved, function(r) {
        .wcRunPriority(r) == highest && .wcCompareRuns(active[[pick]]$run, r) > 0
      }, logical(1)))) pick <- integer()
    }
  } else if (length(eligible) == 1L) {
    active <- eligible
    pick <- 1L
  } else if (!any(lengths(lapply(eligible, function(x) x$ambiguous)))) {
    # With no usable position runs, a unique archive-only folder can still
    # supply wet/dry. It cannot be combined with snapshots from any other folder.
    archives <- Filter(function(x) !is.na(x$archive), eligible)
    if (length(archives) == 1L) {
      active <- archives
      pick <- 1L
    }
  }
  candidate_paths <- vapply(inventory, function(x) x$folder, "")
  if (!length(pick)) return(list(folder = NA_character_, archive = NA_character_, candidates = candidate_paths,
                                  warnings = paste("could not select a WC folder from", paste(candidate_paths, collapse = "; "))))
  chosen <- active[[pick]]
  chosen$candidates <- candidate_paths
  if (length(candidate_paths) > 1L) {
    skipped <- Filter(function(x) x$folder != chosen$folder, inventory)
    describe <- function(x) {
      if (x$rejected) return(paste(x$folder, "(different deployment or device)"))
      if (is.null(x$run)) return(paste(x$folder, "(no uniquely resolved position run)"))
      paste0(x$folder, " [", .wcRunLabel(x$run), "]")
    }
    chosen$warnings <- c(chosen$warnings, sprintf("selected WC folder %s, skipped %s",
      describe(chosen), paste(vapply(skipped, describe, ""), collapse = "; ")))
  }
  chosen
}

.wcPositions <- function(selected) {
  if (is.na(selected$folder)) return(list(positions = NULL, notes = character(), files = character()))
  run <- selected$run
  same_device <- function(r) {
    if (length(selected$ptt) > 1L) return(FALSE)
    !length(r$ptt) || !length(selected$ptt) || identical(selected$ptt, r$ptt)
  }
  other <- Filter(same_device, selected$runs)
  other <- Filter(function(r) is.null(run) || r$stem != run$stem, other)
  # Only borrow non-Fastloc fixes within this directory. Retain identical
  # duplicates once. A selected run's record wins if alternatives disagree.
  extra <- data.table::rbindlist(lapply(other, function(r) {
    p <- r$loc$positions
    if (!is.null(p)) p[p$type %in% "Argos", ]
  }))
  if (nrow(extra)) {
    extra <- unique(extra, by = c("datetime", "type", "lon", "lat", "quality"))
    # Conflicting same-time Argos from alternative runs have no corroboration.
    repeated <- duplicated(extra$datetime) | duplicated(extra$datetime, fromLast = TRUE)
    existing <- run$loc$positions
    extra <- extra[!repeated & !extra$datetime %in% existing$datetime[existing$type %in% "Argos"], ]
  }
  fast <- run$fast$positions
  merged <- if (is.null(fast) || !nrow(fast)) {
    list(data = data.table::rbindlist(list(run$loc$positions, extra), use.names = TRUE, fill = TRUE), conflicts = 0L)
  } else {
    .wcMergePositions(data.table::copy(fast), run$loc$positions, if (nrow(extra)) extra else NULL)
  }
  data <- merged$data
  if (nrow(data)) data.table::setorderv(data, "datetime")
  n_fast <- sum(data$type %in% "FastGPS")
  raw <- run$fast$raw
  if (!is.null(raw)) {
    raw$snapshots <- .wcLinkFastloc(raw, data, run$loc$file)
    raw <- raw[c("snapshots", "measurements")]
  }
  snapshots <- nrow(raw$snapshots) %||% 0L
  invalid <- sum(vapply(selected$runs, function(r) r$invalid, integer(1)))
  has_fastgps <- any(grepl("fastgps\\.csv$", unlist(lapply(selected$runs, function(r) r$members)), ignore.case = TRUE))
  notes <- c(if (snapshots && !n_fast) "snapshots present, zero usable solved Fastloc fixes",
             if (!snapshots && has_fastgps && !n_fast) "FastGPS files present, zero usable Fastloc fixes",
             if (n_fast && identical(run$in_window, 0L)) "zero Fastloc fixes inside the deployment window",
             if (invalid) sprintf("%d WC rows with invalid position or time", invalid),
             if (isTRUE(merged$unpaired)) "could not corroborate a FastGPS/Locations pair; Locations Fastloc fixes skipped",
             if (merged$conflicts) sprintf("%d conflicting FastGPS/Locations matches", merged$conflicts),
             if (any(raw$snapshots$ambiguous)) sprintf("%d ambiguous Fastloc capture(s)", sum(raw$snapshots$ambiguous)),
             if (n_fast && any(!data$timing_eligible[data$type %in% "FastGPS"]))
               "Fastloc timestamps requiring clock review",
             if (n_fast && !is.null(run$fast) && (nrow(fast) %||% 0L) == 0L) "using Locations after FastGPS supplied no usable solves")
  list(positions = if (nrow(data)) list(source = if ((nrow(fast) %||% 0L) > 0L)
    "Wildlife Computers FastGPS" else "Wildlife Computers Locations", data = as.data.frame(data)),
    fastloc = raw, notes = notes, files = unique(c(as.character(data$source_file), merged$paired_files,
      if (snapshots) run$fast$file)), snapshot_file = if (snapshots) run$fast$file,
    n_snapshot_rows = snapshots, n_fastloc = n_fast)
}

# Device identification and fix reporting ----

#' Best-effort Wildlife Computers tag model from a `Summary.csv` in the WC directory (e.g. "MK10",
#' "SPLASH", "MiniPAT", "SPOT"). Returns NULL if no Summary.csv is present or no model column is
#' recognised, in which case the caller reports only the fix count.
#' @keywords internal
#' @noRd
.wcModel <- function(wc_dir, files = NULL) {
  if (is.null(wc_dir) || is.na(wc_dir) || !dir.exists(wc_dir)) return(NULL)
  f <- files %||% list.files(wc_dir, pattern = "Summary\\.csv$", full.names = TRUE, ignore.case = TRUE)
  if (!length(f)) return(NULL)
  s <- tryCatch(data.table::fread(f[1], nrows = 1, showProgress = FALSE), error = function(e) NULL)
  if (is.null(s) || !nrow(s)) return(NULL)
  cand <- grep("^(instr|instrument|model|tag.?model|device|platform)$", names(s), ignore.case = TRUE, value = TRUE)
  for (cc in cand) {
    v <- as.character(s[[cc]][1])
    # a literal "Unknown" in the Summary.csv counts as no instrument name (caller falls back to "WC")
    if (length(v) && !is.na(v) && nzchar(trimws(v)) && !identical(tolower(trimws(v)), "unknown")) return(trimws(v))
  }
  NULL
}

#' Best-effort Wildlife Computers tag serial from the `.wch` archive filename in the WC directory
#' (e.g. "PIN_01_17A0269.wch" -> "17A0269", "19U0836.wch" -> "19U0836"). The serial is the physical-tag
#' identity (reused across redeployments), and unlike the Summary.csv model/PTT it is present on every
#' deployment in practice, so it anchors the ancillary-tag label. Returns NULL when no `.wch` is found.
#' @keywords internal
#' @noRd
.wcSerial <- function(wc_dir) {
  if (is.null(wc_dir) || is.na(wc_dir) || !dir.exists(wc_dir)) return(NULL)
  f <- list.files(wc_dir, pattern = "\\.wch$", full.names = FALSE, ignore.case = TRUE)
  if (!length(f)) return(NULL)
  b <- sub("\\.wch$", "", f[1], ignore.case = TRUE)
  parts <- strsplit(b, "_", fixed = TRUE)[[1]]     # PIN_01_17A0269 -> last token is the serial
  s <- trimws(parts[length(parts)])
  if (nzchar(s)) s else NULL
}

#' Format the position-fix type breakdown for the verbose ancillary line: a single type collapses to
#' "N <Type> fixes"; a mix reads "N fixes (a <T1>, b <T2>)". `types` is the position record's `type`
#' column (User rows are already excluded upstream in `.readPositionsAncillary`).
#' @keywords internal
#' @noRd
.fmtFixTypes <- function(types) {
  types <- types[!is.na(types)]
  n <- length(types)
  plur <- if (n != 1L) "es" else ""
  if (!n) return("0 fixes")
  tab <- sort(table(types), decreasing = TRUE)
  if (length(tab) == 1L) return(sprintf("%s %s fix%s", .formatLargeNumber(n), names(tab), plur))
  parts <- paste(sprintf("%d %s", as.integer(tab), names(tab)), collapse = ", ")
  sprintf("%s fix%s (%s)", .formatLargeNumber(n), plur, parts)
}

# Ancillary stream readers and clock alignment ----

#' Read a co-deployed Wildlife Computers tag's ancillary streams
#'
#' @param locations_file Path to a WC `...Locations.csv` (or NA / nonexistent).
#' @param archive_file Path to a WC `...-Archive.csv` (or NA / nonexistent); supplies the wet/dry signal
#'   and the shared depth channel the clock alignment cross-correlates against.
#' @return A list of typed ancillary records (possibly empty): `positions` (kind "positions" - the COMPLETE
#'   fix history at its own cadence, never snapped to sensor rows) and `dry` (kind "events" -
#'   transition-encoded wet/dry). `archive_file` rides along for the aligner.
#' @keywords internal
#' @noRd
read_wc <- function(locations_file, archive_file, positions = .readPositionsAncillary(locations_file)) {
  # tag the record by assignment, not `c(list(kind = ...), rec)`: prepending via c() silently drops the
  # record's attributes (and class), so a reader that ever attaches one would lose it here without a word.
  tag_kind <- function(rec, kind) { if (is.null(rec)) return(NULL); rec$kind <- kind; rec }

  out <- list()
  if (!is.null(positions)) out$positions <- tag_kind(positions, "positions")
  dry <- .readDryAncillary(archive_file)
  if (!is.null(dry)) out$dry <- tag_kind(dry, "events")
  for (nm in names(out)) .validateAncillary(out[[nm]], nm)
  attr(out, "archive_file") <- archive_file
  out
}


#' Read the Wildlife Computers archival wet/dry ('Dry') signal into an ancillary metadata entry.
#'
#' The WC `...Archive.csv` carries a boolean `Dry` column (a sustained-dry interval means the tag was
#' at the surface). Kept at native rate and transition-encoded in the tag metadata `ancillary` tier -
#' independent surface evidence for the depth zero-offset drift correction, NOT a measurand channel.
#'
#' @param archive_file Path to a WC `...Archive.csv` (or NA / a nonexistent path).
#' @return list(source, encoding, data = data.frame(datetime, dry)) for `meta$ancillary$dry`, or NULL
#'   when the file is absent or has no usable `Dry` column.
#' @keywords internal
#' @noRd
.readDryAncillary <- function(archive_file) {
  if (is.null(archive_file) || is.na(archive_file) || !file.exists(archive_file)) return(NULL)
  hdr <- tryCatch(names(data.table::fread(archive_file, nrows = 0, showProgress = FALSE)), error = function(e) NULL)
  if (is.null(hdr) || !all(c("Time", "Dry") %in% hdr)) return(NULL)
  d <- tryCatch(data.table::fread(archive_file, select = c("Time", "Dry"), showProgress = FALSE),
                error = function(e) NULL)
  if (is.null(d) || nrow(d) == 0) return(NULL)
  # WC archive timestamps are UTC (native); config/event rows carry a blank Dry and are dropped here
  t   <- as.POSIXct(d$Time, format = "%H:%M:%OS %d-%b-%Y", tz = "UTC")
  dv  <- suppressWarnings(as.integer(d$Dry))
  ok  <- !is.na(t) & !is.na(dv)
  if (!any(ok)) return(NULL)
  o   <- order(t[ok]); t <- t[ok][o]; dry <- (dv[ok] == 1L)[o]
  enc <- .transitionEncode(t, dry)
  list(source = "Wildlife Computers conductivity sensor", encoding = "transitions",
       data = data.frame(datetime = enc$datetime, dry = enc$state))
}

#' Read the Wildlife Computers tracking-fix record (`...Locations.csv`) into an ancillary entry.
#'
#' The full tracking-fix history at its own cadence - NOT snapped to sensor rows and NOT trimmed to the
#' recording window - so downstream analyses (tracks, maps, post-deployment drift) keep every fix. Carries
#' the useful WC columns (type, quality). "User"-type rows (deploy/pop-up coordinates, held in
#' meta$deployment) are excluded - they are not tracking fixes and inflate the record; the depth-drift
#' correction ignores them regardless.
#'
#' @param locations_file Path to a WC `...Locations.csv` (or NA / a nonexistent path).
#' @return list(source, data = data.frame(datetime, type, lon, lat, quality)) for
#'   `meta$ancillary$positions`, or NULL when the file is absent or lacks the required columns.
#' @keywords internal
#' @noRd
.readPositionsAncillary <- function(locations_file) {
  if (is.null(locations_file) || is.na(locations_file) || !file.exists(locations_file)) return(NULL)
  d <- .wcReadFixFile(locations_file, fast = FALSE)$positions
  if (is.null(d) || !nrow(d)) return(NULL)
  list(source = "Wildlife Computers Locations",
       data = as.data.frame(d)[, c("datetime", "type", "lon", "lat", "quality")])
}

#' Read the low-rate depth trace from a Wildlife Computers archive (`...-Archive.csv`).
#'
#' The WC tag logs its own pressure (depth) at a low rate alongside the wet/dry signal. This shared
#' physical channel - the same quantity the primary archival tag measures at high rate - is what lets
#' \code{.estimateClockOffset()} recover the offset between the two devices' clocks. Config/event rows
#' carry a blank Depth and are dropped here.
#'
#' @param archive_file Path to a WC `...-Archive.csv` (or NA / a nonexistent path).
#' @return data.frame(t = numeric seconds since epoch, depth) sorted by time, or NULL when the file is
#'   absent or lacks a usable Depth column.
#' @keywords internal
#' @noRd
.readArchiveDepth <- function(archive_file) {
  if (is.null(archive_file) || is.na(archive_file) || !file.exists(archive_file)) return(NULL)
  hdr <- tryCatch(names(data.table::fread(archive_file, nrows = 0, showProgress = FALSE)), error = function(e) NULL)
  if (is.null(hdr) || !all(c("Time", "Depth") %in% hdr)) return(NULL)
  d <- tryCatch(data.table::fread(archive_file, select = c("Time", "Depth"), showProgress = FALSE),
                error = function(e) NULL)
  if (is.null(d) || nrow(d) == 0) return(NULL)
  t  <- as.POSIXct(d$Time, format = "%H:%M:%OS %d-%b-%Y", tz = "UTC")   # WC archive timestamps are UTC
  dp <- suppressWarnings(as.numeric(d$Depth))
  ok <- is.finite(as.numeric(t)) & is.finite(dp)
  if (!any(ok)) return(NULL)
  o <- order(t[ok])
  data.frame(t = as.numeric(t[ok])[o], depth = dp[ok][o])
}

#' Estimate the clock offset between two depth records by depth-vs-depth cross-correlation.
#'
#' Both series measure the same physical quantity (depth), so the lag that maximises their correlation
#' is the offset between the devices' clocks. A single constant offset is estimated (drift is negligible
#' in practice). The reference is `ref_*` (the primary tag); the returned `lag` is the value in seconds to
#' \strong{add} to the `wc_*` (moving) timestamps to place them on the reference timeline. The search is
#' coarse (10 s) then refined (1 s) over `[-max.lag, +max.lag]`.
#'
#' @param ref_t,ref_d Reference time (numeric seconds) and depth (the primary archival tag).
#' @param wc_t,wc_d Moving time (numeric seconds) and depth (the Wildlife Computers archive).
#' @param control A `nautilus_alignment` control (uses `max.lag`, `min.overlap`, `min.correlation`).
#' @return list(status = "aligned"|"abstained", lag, correlation, correlation.unaligned, overlap.sec,
#'   reason_code, reason). `lag` is present (best estimate) even on abstain for diagnostics.
#' @keywords internal
#' @noRd
.estimateClockOffset <- function(ref_t, ref_d, wc_t, wc_d, control) {
  abstain <- function(reason_code, reason, ...) {
    c(list(status = "abstained", reason_code = reason_code, reason = reason), list(...))
  }
  okr <- is.finite(ref_t) & is.finite(ref_d); ref_t <- ref_t[okr]; ref_d <- ref_d[okr]
  okw <- is.finite(wc_t)  & is.finite(wc_d);  wc_t  <- wc_t[okw];  wc_d  <- wc_d[okw]
  if (length(ref_t) < 10L || length(wc_t) < 10L)
    return(abstain("no_shared_depth_samples", "no shared depth samples"))

  # overlap window shared by both records
  lo <- max(min(ref_t), min(wc_t)); hi <- min(max(ref_t), max(wc_t))
  overlap <- hi - lo
  if (!is.finite(overlap) || overlap < control$min.overlap * 60)
    return(abstain("insufficient_overlap",
                   sprintf("depth overlap %s < %g min", .fmt_duration(max(overlap, 0)), control$min.overlap),
                   overlap.sec = max(overlap, 0)))

  # decimate a very dense reference (e.g. 100 Hz over days) so the one-off interpolation stays cheap;
  # the target is only a ~1 Hz comparison grid, so a few hundred thousand reference points is ample
  if (length(ref_t) > 5e5L) { idx <- unique(round(seq(1, length(ref_t), length.out = 5e5L)))
                              ref_t <- ref_t[idx]; ref_d <- ref_d[idx] }
  g   <- seq(lo, hi, by = 2)                                   # 1 Hz is overkill; 0.5 Hz grid
  ref <- stats::approx(ref_t, ref_d, xout = g, rule = 2)$y
  if (!any(is.finite(ref)) || stats::sd(ref, na.rm = TRUE) < 0.5)
    return(abstain("flat_reference_depth", "reference depth too flat to align (no dives to lock onto)"))

  corAt <- function(L) {
    w <- stats::approx(wc_t + L, wc_d, xout = g, rule = 2)$y
    suppressWarnings(stats::cor(ref, w, use = "complete.obs"))
  }
  span   <- control$max.lag
  coarse <- seq(-span, span, by = 10)
  cc     <- vapply(coarse, corAt, numeric(1))
  if (!any(is.finite(cc))) return(abstain("degenerate_correlation", "degenerate cross-correlation"))
  bi <- which.max(cc)
  if (bi == 1L || bi == length(coarse))
    return(abstain("search_edge", "best lag at search edge (increase alignment max.lag)",
                   lag = coarse[bi], correlation = cc[bi], overlap.sec = overlap))
  c0   <- coarse[bi]
  fine <- seq(c0 - 9, c0 + 9, by = 1)
  ccf  <- vapply(fine, corAt, numeric(1))
  bestL <- fine[which.max(ccf)]; bestcor <- max(ccf, na.rm = TRUE)
  cor0  <- corAt(0)
  if (!is.finite(bestcor) || bestcor < control$min.correlation)
    return(abstain("low_correlation",
                   sprintf("peak correlation %.2f < %.2f", bestcor, control$min.correlation),
                   lag = bestL, correlation = bestcor, correlation.unaligned = cor0, overlap.sec = overlap))
  list(status = "aligned", lag = bestL, correlation = bestcor,
       correlation.unaligned = cor0, overlap.sec = overlap,
       reason_code = NA_character_, reason = NA_character_)
}

#' Align the Wildlife Computers ancillary streams onto the primary tag's clock.
#'
#' Reads the WC archive depth, estimates the constant clock offset against the primary tag's depth
#' (\code{.estimateClockOffset}), and - when the estimate is trustworthy - shifts every WC-clock stream
#' (`positions`, `dry`) by that offset so they share the primary tag's timeline. The primary sensor data
#' is the reference and is never moved. Abstains (shifting nothing) whenever there is no shared depth
#' channel or the evidence is too weak; the outcome is always recorded for provenance.
#'
#' @param sensor_data The assembled primary-tag data.table (needs `datetime` and `depth`).
#' @param positions_anc,dry_anc The WC ancillary lists (or NULL) to be shifted in place.
#' @param archive_file Path to the WC `...-Archive.csv` supplying the shared depth channel.
#' @param control A `nautilus_alignment` control.
#' @return list(positions_anc, dry_anc, info) where `info` is the provenance record stored in
#'   `meta$ancillary$alignment`.
#' @keywords internal
#' @noRd
.alignWCClocks <- function(sensor_data, positions_anc, dry_anc, archive_file, control) {
  none <- function(status, reason_code, reason) list(positions_anc = positions_anc, dry_anc = dry_anc,
    info = list(method = control$method, status = status, reason_code = reason_code, reason = reason,
                offset.seconds = 0, correlation = NA_real_))
  if (identical(control$method, "none"))
    return(none("disabled", "alignment_disabled", "alignment method = none"))
  if (is.null(positions_anc) && is.null(dry_anc))
    return(none("abstained", "no_wc_streams", "no Wildlife Computers streams to align"))
  if (is.null(sensor_data[["depth"]]) || !any(is.finite(sensor_data$depth)))
    return(none("abstained", "primary_depth_missing", "primary tag has no depth channel"))
  arch <- .readArchiveDepth(archive_file)
  if (is.null(arch))
    return(none("abstained", "no_archive_depth", "no shared depth channel in WC archive"))

  est <- .estimateClockOffset(as.numeric(sensor_data$datetime), sensor_data$depth,
                              arch$t, arch$depth, control)
  info <- list(method = control$method, status = est$status,
               reason_code = est$reason_code %||% NA_character_, reason = est$reason %||% NA_character_,
               offset.seconds = if (identical(est$status, "aligned")) est$lag else 0,
               correlation = est$correlation %||% NA_real_,
               correlation.unaligned = est$correlation.unaligned %||% NA_real_,
               overlap.seconds = est$overlap.sec %||% NA_real_)
  if (!identical(est$status, "aligned")) return(c(list(positions_anc = positions_anc, dry_anc = dry_anc), list(info = info)))

  # apply the shift to every WC-clock stream (constant offset preserves the dry transition structure)
  shift <- est$lag
  n_fix <- 0L
  if (!is.null(positions_anc)) {
    pos <- positions_anc$data
    legacy <- if (is.null(pos$clock_basis)) rep(TRUE, nrow(pos)) else pos$clock_basis == "legacy_wc"
    captured <- if (is.null(pos$capture_datetime)) rep(FALSE, nrow(pos)) else !is.na(pos$capture_datetime)
    pos$datetime[legacy] <- pos$datetime[legacy] + shift
    # Fit the capture time on the same clock as the archive. The corrected WC
    # solution time stays untouched, even when the display/analysis time changes.
    pos$datetime[captured] <- pos$capture_datetime[captured] + shift
    if (!is.null(pos$clock_basis)) pos$clock_basis[legacy | captured] <- "primary"
    if (!is.null(pos$timing_eligible)) pos$timing_eligible[captured] <- TRUE
    n_fix <- sum(legacy | captured)
    positions_anc$data <- pos[order(pos$datetime), , drop = FALSE]
  }
  if (!is.null(dry_anc))       dry_anc$data$datetime <- dry_anc$data$datetime + shift
  info$n_fixes_shifted <- n_fix
  list(positions_anc = positions_anc, dry_anc = dry_anc, info = info)
}

#' Report the clock-alignment outcome as one detailed-level line.
#'
#' @param info The `aln$info` provenance record from \code{.alignWCClocks}.
#' @param lvl The resolved verbosity level.
#' @keywords internal
#' @noRd
.reportAlignment <- function(info, lvl) {
  if (is.null(info) || identical(info$status, "disabled")) return(invisible())
  # nested (level-2) beneath the "ancillary tag" line, as the operation applied to that device's streams;
  # an abstention is ALSO collected for the run summary independently, so the plain nested line is enough.
  if (identical(info$status, "aligned")) {
    .log_subdetail(lvl, "clock alignment: shifted streams by ",
                sprintf("%+d s", as.integer(round(info$offset.seconds))),
                " (cor = ", sprintf("%.2f", info$correlation), ")")
  } else {
    .log_subdetail(lvl, "clock alignment: not applied \u2014 ", info$reason)
  }
  invisible()
}
