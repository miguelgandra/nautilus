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
