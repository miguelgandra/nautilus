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
