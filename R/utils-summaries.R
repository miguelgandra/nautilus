# Summary construction, metadata, formatting and printing.

# summarizeTagData helpers ----

#' Render the SUMMARY block as short, titled sections rather than one dense line per topic.
#'
#' The information is unchanged and so is its verbosity gating - what moves is the layout. A single line
#' carrying six coverage counts is quick to write and slow to read; the same six as an aligned column
#' under a heading can be scanned without parsing prose. Sections appear only when they have something
#' to say, so a run without a roster, without dives or without exclusions simply omits them.
#' @param lvl Resolved verbosity.
#' @param st The finished summary table.
#' @param has_roster Whether `deployments` completed the roster, which is what makes the
#'   included/excluded split meaningful.
#' @keywords internal
#' @noRd
.summaryReport <- function(lvl, st, has_roster) {
  rostered <- has_roster && "status" %in% names(st)
  incl     <- if (rostered) st[st$status == "included", , drop = FALSE] else st
  n        <- nrow(incl)
  tick     <- cli::col_green(cli::symbol$tick)
  cross    <- cli::col_red(cli::symbol$cross)

  ## Deployments -----------------------------------------------------------------------------------
  .log_section(lvl, "Deployments")
  if (rostered) {
    n_excl <- nrow(st) - n
    # "Total", not "Roster": under a "Deployments" heading the plain word needs no explaining, and
    # the roster is a concept from the `deployments` argument rather than one the reader arrives with.
    .log_rows(lvl, c(Total = nrow(st), Included = n, Excluded = n_excl),
              symbols = c(tick, tick, if (n_excl > 0) cross else tick))
  } else {
    .log_rows(lvl, stats::setNames(n, if (n == 1) "Tag summarised" else "Tags summarised"),
              symbols = tick)
  }

  ## Data availability -----------------------------------------------------------------------------
  # detailed-only, as before: a completeness check for spotting the deployments that never had
  # calculateTailBeats() run, or that carry no magnetometer or positions
  if (lvl >= 2L && n > 0) {
    cnt  <- function(col) if (col %in% names(incl)) sum(is.finite(incl[[col]])) else 0L
    p    <- if ("n_positions" %in% names(incl)) incl$n_positions else rep(NA_real_, n)
    rows <- c(Depth = cnt("depth_max"), Temperature = cnt("temp_max"), Activity = cnt("vedba_mean"),
              `Tail-beats` = cnt("tbf_mean"), Paddle = cnt("speed_mean"),
              Positions = sum(is.finite(p) & p > 0))
    .log_section(lvl, sprintf("Data availability (%d %s)", n, if (rostered) "included" else "processed"),
                 min_level = 2L)
    .log_rows(lvl, rows, min_level = 2L)
  }

  ## Dives -----------------------------------------------------------------------------------------
  if (lvl >= 2L && "n_dives" %in% names(incl)) .summaryDiveSection(lvl, incl)

  ## Excluded deployments --------------------------------------------------------------------------
  if (lvl >= 2L && rostered) {
    ex <- st$id[st$status == "excluded"]
    if (length(ex)) {
      .log_section(lvl, "Excluded deployments", min_level = 2L)
      shown <- if (length(ex) > 12L) paste0(paste(utils::head(ex, 12L), collapse = ", "),
                                            sprintf(", ... (+%d more)", length(ex) - 12L))
               else paste(ex, collapse = ", ")
      .log_block(lvl, shown, min_level = 2L)
    }
  }
  cli::cli_text("")
  invisible()
}

#' The dive section of the SUMMARY block, present once detectDives() has annotated any deployment.
#' @keywords internal
#' @noRd
.summaryDiveSection <- function(lvl, incl) {
  nd    <- incl$n_dives
  have  <- is.finite(nd)                                  # the deployments that carry the block
  n_dep <- sum(have)
  if (!n_dep) return(invisible())
  tot <- sum(nd[have])

  if (tot == 0) {
    .log_section(lvl, "Dives", min_level = 2L)
    .log_block(lvl, sprintf("None detected in %d annotated deployment%s.",
                            n_dep, if (n_dep != 1) "s" else ""), min_level = 2L)
    return(invisible())
  }

  # "across N deployments" counts the ones that HAVE dives, not the ones that were annotated - a cohort
  # where 3 of 10 tags dived otherwise reads "across 10 deployments"
  n_with <- sum(nd[have] > 0)
  # no pooled dive list exists here, so the typical duration is a median of per-deployment medians. Said
  # plainly, because it is the kind of number that gets copied into a methods section.
  med  <- stats::median(incl$dive_duration_median_min[have], na.rm = TRUE)
  rows <- c(Total = format(tot, big.mark = ","),
            `With dives` = format(n_with),
            `Typical duration` = sprintf("%.1f min (median of deployment medians)", med),
            Longest = sprintf("%.1f min", max(incl$dive_duration_max_min[have], na.rm = TRUE)),
            Deepest = sprintf("%.1f m", max(incl$dive_depth_max_m[have], na.rm = TRUE)))

  n_inc <- sum(incl$dives_incomplete[have], na.rm = TRUE)
  if (n_inc > 0) {
    n_tr <- sum(incl$dives_truncated[have], na.rm = TRUE)
    n_gp <- sum(incl$dives_gapped[have], na.rm = TRUE)
    # the two causes overlap, so they can sum past the total. Say so when they actually do, rather than
    # let "2 incomplete: 2 truncated, 1 gap-interrupted" read as an arithmetic error.
    rows <- c(rows, Incomplete = sprintf("%s (%s truncated, %s gap-interrupted%s)",
                                         format(n_inc, big.mark = ","), format(n_tr, big.mark = ","),
                                         format(n_gp, big.mark = ","),
                                         if (n_tr + n_gp > n_inc) "; a dive can be both" else ""))
  }
  .log_section(lvl, "Dives", min_level = 2L)
  .log_rows(lvl, rows, min_level = 2L)
  invisible()
}

################################################################################
# Per-deployment summary (internal; reused by summary.nautilus_tag) ############
################################################################################

#' One-row, typed summary for a single deployment.
#' @note This function is intended for internal use within the `nautilus` package.
#' @keywords internal
#' @noRd

.summarize <- function(data_individual, tbf.method = NULL,
                       meta.req = list(fields = character(0), traits = character(0))) {

  if (is.null(data_individual) || nrow(data_individual) == 0) return(NULL)
  dt <- data_individual

  # structural validation: skip a malformed deployment with a clear warning rather than silently producing
  # Inf/garbage (missing / non-POSIXct datetime) or mixing animals (several IDs collapsed into one row)
  if (!"ID" %in% names(dt)) { warning("summarizeTagData: a deployment has no 'ID' column; skipped.", call. = FALSE); return(NULL) }
  ids <- unique(dt[["ID"]]); ids <- ids[!is.na(ids)]
  if (!length(ids)) { warning("summarizeTagData: a deployment has no non-missing 'ID'; skipped.", call. = FALSE); return(NULL) }
  id <- as.character(ids[1])
  if (length(ids) > 1L) {
    warning(sprintf("summarizeTagData: a deployment table contains %d IDs (%s); it must be one animal per deployment - skipped.",
                    length(ids), paste(utils::head(ids, 4L), collapse = ", ")), call. = FALSE)
    return(NULL)
  }
  if (!"datetime" %in% names(dt) || !inherits(dt[["datetime"]], "POSIXt") || all(is.na(dt[["datetime"]]))) {
    warning(sprintf("summarizeTagData: deployment '%s' has no valid POSIXct 'datetime' column; skipped.", id), call. = FALSE)
    return(NULL)
  }

  meta <- .getMeta(.ensureMeta(dt))
  process_steps <- Filter(function(p) identical(p$step, "processTagData"), meta$processing %||% list())
  process_status <- if (length(process_steps)) tail(process_steps, 1L)[[1L]]$status else NA_character_

  # scalar coercions tolerant of NULL / NA / wrong-length metadata fields
  s_chr <- function(v) { v <- v %||% NA_character_; if (length(v) != 1) NA_character_ else as.character(v) }
  s_num <- function(v) { v <- .asNumericSafe(v %||% NA_real_); if (length(v) != 1) NA_real_ else v }
  s_lgl <- function(v) {                                   # tolerant logical (handles 0/1, "TRUE"/"yes", NA)
    v <- v %||% NA; if (length(v) != 1 || is.na(v)) return(NA)
    if (is.character(v)) tolower(v) %in% c("true", "1", "yes", "y", "t") else as.logical(v)
  }
  # statistic over a (possibly absent / all-NA) numeric column -> NA when unavailable
  cstat <- function(col, fun) {
    if (!col %in% names(dt)) return(NA_real_)
    v <- dt[[col]]; v <- v[is.finite(v)]
    if (!length(v)) return(NA_real_)
    as.numeric(fun(v))
  }
  hrs  <- function(a, b) as.numeric(difftime(b, a, units = "hours"))

  # the deployment window is the data's own datetime range. After filterDeploymentData() this is the
  # TRUE on-animal recording period; the broad metadata deploy/popup window (which includes pre- and
  # post-deployment drift) is intentionally NOT duplicated here - read it from getTagMetadata() if needed.
  record_start <- min(dt[["datetime"]], na.rm = TRUE)
  record_end   <- max(dt[["datetime"]], na.rm = TRUE)
  # position fixes: TOTAL count within the record span, from the canonical complete record
  # (meta$ancillary$positions); post-deployment drift fixes are excluded here (the full record is in
  # getTagMetadata()$ancillary$positions). NA when the tag carries no position stream at all.
  has_positions <- !is.null(.getMeta(dt)$ancillary$positions)
  pos <- .tagPositions(dt)
  if (nrow(pos))
    pos <- pos[!is.na(pos$datetime) & pos$datetime >= record_start & pos$datetime <= record_end, , drop = FALSE]
  n_positions <- if (has_positions) nrow(pos) else NA_integer_
  vv_min <- cstat("vertical_velocity", min)               # most negative vertical speed = fastest ascent
  # Tail-beat metrics (NA unless calculateTailBeats() has run). The estimate columns are named after the
  # backend that produced them, so the one to report is resolved from the data - which tbf_hz_* columns
  # actually carry values - and never from the metadata, which does not survive rbind, a CSV round trip
  # or dplyr::mutate. The resolved backend is reported alongside the value as `tbf_method`, so a cohort
  # pooled from deployments that used different backends is visible rather than silently blended.
  # No detectable beat is not a missing processing stage: retain this deployment's valid depth,
  # temperature and other metrics even when a backend was requested for the cohort. Keep the strict
  # forced-method check for deployments where another backend DID produce an estimate.
  tbf_col <- .tbfResolve(dt, "hz")
  if (!is.null(tbf_col) && !is.null(tbf.method))
    tbf_col <- .tbfResolve(dt, "hz", method = tbf.method)
  tbf_method <- .tbfMethodOf(tbf_col)
  pct_swimming <- if ("tbf_swimming" %in% names(dt)) {
    sw <- dt[["tbf_swimming"]]; sw <- sw[!is.na(sw)]
    if (length(sw)) 100 * mean(as.numeric(sw)) else NA_real_
  } else NA_real_

  out <- data.frame(
    id                    = id,
    animal_id             = s_chr(meta$animal_id),
    tag_model             = s_chr(meta$tag$model),
    tag_type              = s_chr(meta$tag$type),
    attachment_site       = s_chr(meta$deployment$attachment_site),
    record_start          = record_start,
    record_end            = record_end,
    record_duration_h     = hrs(record_start, record_end),
    processing_status     = s_chr(process_status),
    n_samples             = nrow(dt),
    sampling_hz           = s_num(meta$sensors$sampling_hz_original),
    depth_mean            = cstat("depth", mean),
    depth_max             = cstat("depth", max),
    temp_mean             = cstat("temp", mean),
    temp_min              = cstat("temp", min),
    temp_max              = cstat("temp", max),
    vedba_mean            = cstat("vedba", mean),
    odba_mean             = cstat("odba", mean),
    tbf_mean              = if (is.null(tbf_col)) NA_real_ else cstat(tbf_col, mean),
    tbf_method            = tbf_method,
    pct_swimming          = pct_swimming,
    paddle_wheel          = s_lgl(meta$tag$paddle_wheel),
    speed_mean            = cstat("paddle_speed", mean),
    speed_max             = cstat("paddle_speed", max),
    descent_rate_max      = cstat("vertical_velocity", max),
    ascent_rate_max       = if (is.na(vv_min)) NA_real_ else -vv_min,
    n_positions           = n_positions,
    stringsAsFactors      = FALSE,
    check.names           = FALSE
  )

  for (channel in intersect(.oxygenChannels(), names(dt))) {
    out[[paste0(channel, "_n")]] <- sum(is.finite(dt[[channel]]))
    out[[paste0(channel, "_mean")]] <- cstat(channel, mean)
    out[[paste0(channel, "_min")]] <- cstat(channel, min)
    out[[paste0(channel, "_max")]] <- cstat(channel, max)
  }

  # Requested deployment metadata and biometric traits, read through the shared declaration so a
  # processed deployment and a roster-only one are filled from the same list of fields.
  mb <- .summaryMetaRow(meta, meta.req$fields, meta.req$traits)
  if (length(mb))
    out <- cbind(out, as.data.frame(mb, stringsAsFactors = FALSE, check.names = FALSE))

  # optional dive block, appended only for data that have been through detectDives(). A non-numeric
  # dive_id is not a dive annotation, and is left out rather than guessed at (same tolerance as cstat()).
  if (all(c("dive_id", "dive_phase", "depth") %in% names(dt)) && is.numeric(dt[["dive_id"]]))
    out <- cbind(out, .summarizeDives(dt, id))
  out
}

#' Per-deployment dive block for the summary table.
#'
#' The statistics are NOT recomputed here: the deployment is reduced with `.diveMetricsOne()`, the
#' same engine [diveMetrics()] calls, so a dive count or a median duration quoted from the
#' summary is by construction the one the per-dive table gives. Reimplementing them is how the two
#' functions would drift apart and disagree in a publication.
#'
#' The reduction is pinned to the canonical `datetime` / `depth` columns, which is what everything
#' upstream of here produces. A caller who ran [diveMetrics()] against differently named
#' columns would get a table this block does not match - the guard below requires the canonical names
#' to be present, so the mismatch cannot pass silently as a wrong number.
#'
#' A deployment whose `dive_id` is 0 throughout yields a 0-row reduction, hence `n_dives = 0` and NA
#' statistics - a clean "no dives detected" row rather than an error. The censoring counts stay 0 there,
#' since counting over an empty table is unambiguous.
#' @keywords internal
#' @noRd
.summarizeDives <- function(dt, id) {
  dm <- .diveMetricsOne(dt, id, "datetime", "depth",
                        variables = NULL, circular.variables = NULL,
                        statistics = "mean", by.phase = FALSE)
  # statistic over a per-dive column -> NA when there are no dives (or no usable values)
  dstat <- function(col, fun) {
    v <- dm[[col]]; v <- v[is.finite(v)]
    if (!length(v)) return(NA_real_)
    as.numeric(fun(v))
  }
  data.frame(
    n_dives                  = nrow(dm),
    dive_duration_median_min = dstat("duration_s", stats::median) / 60,
    dive_duration_max_min    = dstat("duration_s", max) / 60,
    dive_depth_median_m      = dstat("max_depth_m", stats::median),
    dive_depth_max_m         = dstat("max_depth_m", max),
    # the record, not the animal, set the extent of these dives (a dive can be both truncated and gapped)
    dives_incomplete         = sum(!dm$complete, na.rm = TRUE),
    dives_truncated          = sum(dm$truncated_start | dm$truncated_end, na.rm = TRUE),
    dives_gapped             = sum(dm$n_gaps > 0, na.rm = TRUE),
    stringsAsFactors         = FALSE,
    check.names              = FALSE
  )
}

#' Complete the study roster: add a row for every deployment in `deployments`, with a status flag.
#'
#' Processed deployments keep their full metrics (status "included"); deployments present in the QC
#' roster but absent from the processed data get NA metrics, their identity filled from the roster, and
#' status "excluded". `status` is intentionally coarse: summarizeTagData cannot reliably attribute WHY a
#' deployment is absent (a QC error, a sensor exclusion, or a manual drop), so the detailed reasons stay
#' in issues(). The `nautilus_deployments` table is normalised to canonical role names, so identity is
#' read straight off it (optional roles such as tag_type/attachment_site/paddle_wheel may be absent).
#' @keywords internal
#' @noRd
.completeRoster <- function(summary_table, deployments,
                            meta.req = list(fields = character(0), traits = character(0))) {
  rid  <- as.character(deployments[["id"]])
  pick <- function(col) if (col %in% names(deployments)) deployments[[col]] else rep(NA, length(rid))
  lgl  <- function(v) {                          # NA-preserving (unknown paddle stays NA, not silently FALSE)
    if (is.character(v)) { out <- tolower(v) %in% c("true", "1", "yes", "y", "t"); out[is.na(v)] <- NA; out }
    else as.logical(v)
  }

  roster_traits <- if (length(meta.req$traits) == 1L && is.na(meta.req$traits))
    attr(deployments, "nautilus.columns")$traits %||% character(0) else meta.req$traits
  summary_table$status <- rep("included", nrow(summary_table))   # length-safe on an empty (all-excluded) table
  missing_ids <- setdiff(rid, summary_table$id)
  if (length(missing_ids)) {
    add <- summary_table[rep(NA_integer_, length(missing_ids)), , drop = FALSE]   # NA rows, types preserved
    rownames(add) <- NULL
    m <- match(missing_ids, rid)
    add$id <- missing_ids
    if ("animal_id" %in% names(add))       add$animal_id       <- as.character(pick("animal_id"))[m]
    if ("tag_model" %in% names(add))       add$tag_model       <- as.character(pick("tag_model"))[m]
    if ("tag_type" %in% names(add))        add$tag_type        <- as.character(pick("tag_type"))[m]
    if ("attachment_site" %in% names(add)) add$attachment_site <- as.character(pick("attachment_site"))[m]
    if ("paddle_wheel" %in% names(add))    add$paddle_wheel    <- lgl(pick("paddle_wheel"))[m]

    # The metadata a deployment came with does not stop being true because its data never arrived. A
    # tag that was never recovered has no record, no depth and no dive - but it was still attached to a
    # known animal, on a known date, at a known place, and the roster is holding all of it. Filled from
    # the SAME field declaration the processed rows are read through, so the two cannot drift.
    spec <- .summaryMetaFields()
    for (f in intersect(meta.req$fields, names(add))) {
      src <- spec[[f]]$roster
      if (!src %in% names(deployments)) next
      val <- deployments[[src]][m]
      add[[f]] <- switch(spec[[f]]$type,
        # pick() yields a logical NA vector for an absent role, and assigning that into a POSIXct
        # column silently retypes the whole column, so datetimes are only taken when genuinely POSIXt
        time = if (inherits(deployments[[src]], "POSIXt")) val else add[[f]],
        num  = .asNumericSafe(val),
        as.character(val))
    }
    # Traits keep the names they were declared with at import, so the roster carries them verbatim.
    # When the caller asked for "whatever traits exist" and NO processed deployment carried any - every
    # tag excluded, or a cohort imported without biometrics - the roster is the only source, so its
    # non-role columns supply both the names and the values. metadataColumns() IS the role vocabulary,
    # which is what lets a trait be told from a mapped field without a second list to keep in step.
    tr <- setdiff(names(add), c(names(.summaryTemplate()), .summaryDiveCols(), meta.req$fields, "status"))
    want <- meta.req$traits
    if (length(want) == 1L && is.na(want)) {
      # The traits the caller DECLARED at import, which checkDeploymentMetadata() records on the roster.
      # Taking every non-role column instead swept the whole workbook in - and only down this path, so a
      # study column appeared on excluded rows and was NA on every processed one.
      tr <- union(tr, attr(deployments, "nautilus.columns")$traits %||% character(0))
    } else tr <- union(tr, want)
    for (tn in intersect(tr, names(deployments))) {
      val <- deployments[[tn]][m]
      if (!tn %in% names(add)) add[[tn]] <- rep(if (is.numeric(val)) NA_real_ else NA, nrow(add))
      add[[tn]] <- if (is.numeric(add[[tn]]) || is.numeric(val)) .asNumericSafe(val) else as.character(val)
      if (!tn %in% names(summary_table)) summary_table[[tn]] <- rep(NA, nrow(summary_table))
    }
    add <- add[, union(names(summary_table), names(add)), drop = FALSE]
    add$status <- "excluded"
    summary_table <- rbind(summary_table, add)
  }

  # COMPLETE, never override. A processed deployment's own metadata stays authoritative - it is what the
  # processing actually used - but where the tag carries nothing the roster may still know, and leaving
  # the cell empty recreates the very asymmetry this function exists to remove: a column populated on
  # excluded rows and blank on included ones. Bites hardest on a role added after a cohort was imported,
  # like `animal_id`, which would otherwise need a full re-import to appear.
  fillable <- intersect(c("animal_id", "tag_model", "tag_type", "attachment_site",
                          meta.req$fields, roster_traits),
                        intersect(names(summary_table), names(deployments)))
  if (length(fillable)) {
    mm <- match(summary_table$id, rid)
    for (cc in fillable) {
      gap <- is.na(summary_table[[cc]]) & !is.na(mm)
      if (!any(gap)) next
      val <- deployments[[cc]][mm[gap]]
      summary_table[[cc]][gap] <- if (inherits(summary_table[[cc]], "POSIXt")) {
        if (inherits(deployments[[cc]], "POSIXt")) val else next
      } else if (is.numeric(summary_table[[cc]])) .asNumericSafe(val) else as.character(val)
    }
  }

  # order by the roster (deployment order); any processed ids not in the roster trail at the end
  ord <- c(match(rid[rid %in% summary_table$id], summary_table$id),
           which(!summary_table$id %in% rid))
  summary_table <- summary_table[ord, , drop = FALSE]
  rownames(summary_table) <- NULL

  summary_table
}

################################################################################
# nautilus_summary class + print method ########################################
################################################################################

#' Optional oxygen columns, included when the cohort has oxygen data
#' @keywords internal
#' @noRd
.summaryOxygenCols <- function() {
  as.vector(sapply(.oxygenChannels(), function(ch) paste0(ch, c("_n", "_mean", "_min", "_max"))))
}

#' A 0-row data frame carrying the fixed schema and types that `.summarize` produces. It seeds an
#' empty summary so the typed contract and roster completion work even if no deployment yields a row.
#' @keywords internal
#' @noRd
.summaryTemplate <- function() {
  ps <- as.POSIXct(character(0), tz = "UTC")
  data.frame(id = character(0), animal_id = character(0), tag_model = character(0), tag_type = character(0), attachment_site = character(0),
             record_start = ps, record_end = ps, record_duration_h = numeric(0),
             processing_status = character(0), n_samples = integer(0),
             sampling_hz = numeric(0), depth_mean = numeric(0), depth_max = numeric(0), temp_mean = numeric(0),
             temp_min = numeric(0), temp_max = numeric(0), vedba_mean = numeric(0), odba_mean = numeric(0),
             tbf_mean = numeric(0), tbf_method = character(0), pct_swimming = numeric(0),
             paddle_wheel = logical(0), speed_mean = numeric(0),
             speed_max = numeric(0), descent_rate_max = numeric(0), ascent_rate_max = numeric(0),
             n_positions = integer(0), stringsAsFactors = FALSE, check.names = FALSE)
}

#' Construct a nautilus_summary (a typed per-deployment summary data frame).
#' @keywords internal
#' @noRd
.newSummary <- function(df, error.stat = "sd") {
  if (is.null(df)) df <- data.frame()
  attr(df, "error.stat") <- error.stat
  class(df) <- c("nautilus_summary", "data.frame")
  df
}

#' The rendering order of `status`, which is a controlled vocabulary rather than an arbitrary label.
#'
#' Sorted alphabetically it reads "excluded" first, which inverts the emphasis of every grouped table:
#' the analysed cohort is the subject and the exclusions are the caveat. Declared here, next to the
#' function that applies it, so the convention is a named rule rather than a string buried in `format()`.
#' @keywords internal
#' @noRd
.summaryStatusOrder <- function() c("included", "excluded")

#' The grouping column as an ordered factor, with the missing rows kept as their own trailing group.
#'
#' A deployment whose grouping value is unknown is a fact about the cohort, not a row to drop, so it
#' becomes an explicit "(missing)" group placed last. Order of the rest: an explicit `group.order`
#' first, then a factor's own levels - that is usually why it is a factor - and otherwise a natural
#' sort. Unused levels are dropped so an empty group never renders.
#'
#' `group.order` may name only some of the groups. Naming the one that matters and leaving the rest to
#' sort is the common case ("included first"), and the alternative - requiring every level - turns a
#' cohort gaining one new value into a broken call.
#' @keywords internal
#' @noRd
.summaryGroupFactor <- function(v, group.order = NULL, missing.label = "(missing)") {
  na <- is.na(v)
  lv <- if (is.factor(v)) levels(droplevels(v[!na])) else sort(unique(as.character(v[!na])))
  if (length(group.order)) lv <- c(intersect(group.order, lv), setdiff(lv, group.order))
  ch <- as.character(v); ch[na] <- missing.label
  factor(ch, levels = c(lv, if (any(na)) missing.label))
}

#' Validate `group.order =` against the groups the column actually holds.
#'
#' An unrecognised value is an error rather than a silently ignored entry: `group.order` exists to fix
#' an order the caller can see is wrong, so a typo that leaves the order untouched is the one failure
#' they would not think to check for. The missing group is not orderable - it always trails - so naming
#' it is refused explicitly rather than accepted and ignored.
#' @param v The grouping column, before it becomes a factor.
#' @keywords internal
#' @noRd
.assert_group_order <- function(group.order, v, missing.label = "(missing)") {
  if (is.null(group.order)) return(NULL)
  if (!is.character(group.order) || !length(group.order) || anyNA(group.order))
    .abort(c("{.arg group.order} must be a character vector of group values.",
             "i" = "e.g. {.code group.order = c(\"included\", \"excluded\")}."))
  if (anyDuplicated(group.order))
    .abort("{.arg group.order} names {.val {unique(group.order[duplicated(group.order)])}} more than once.")
  have <- sort(unique(as.character(v[!is.na(v)])))
  if (missing.label %in% group.order)
    .abort(c("{.arg group.order} cannot place {.val {missing.label}}.",
             "i" = "Deployments with no grouping value always form the last group."))
  unknown <- setdiff(group.order, have)
  if (length(unknown))
    .abort(c("{.arg group.order} names {cli::qty(length(unknown))}group{?s} not in this summary: {.val {unknown}}.",
             "i" = "Available group{?s}: {.val {have}}."))
  group.order
}

#' Validate `order.by =` and return it as a list of numeric sort keys.
#'
#' A leading `-` marks a descending key, the spelling `data.table::setorder()` uses. It is read as a
#' marker only where the full string does not name a column, so a covariate genuinely called `-x` still
#' sorts on itself.
#'
#' Every key is reduced to `xtfrm()` ranks, negated where descending: one uniform numeric key whatever
#' the column's type - character, factor, POSIXct or numeric - so the same argument orders a cohort by
#' name, by tagging date or by depth without special cases. Missing values become `Inf` rather than
#' staying `NA`, which puts them last in BOTH directions: a deployment with no depth belongs under the
#' ones that have it, not above them because the sort was reversed. Excluded deployments carry `NA` for
#' every metric, so this is the common case rather than an edge one.
#' @param df The table being ordered, so a name is checked against the columns that actually exist.
#' @return A list of numeric sort keys in the order given; empty when nothing was asked for.
#' @keywords internal
#' @noRd
.summarySortKeys <- function(order.by, df) {
  if (is.null(order.by)) return(list())
  if (!is.character(order.by) || !length(order.by) || anyNA(order.by) || any(!nzchar(order.by)))
    .abort(c("{.arg order.by} must be a character vector of column names.",
             "i" = "Prefix a name with {.code -} to sort it descending, e.g. {.code c(\"sex\", \"-depth_max\")}."))
  # the marker is only a marker when the whole string is not itself a column
  desc <- !order.by %in% names(df) & startsWith(order.by, "-")
  cols <- ifelse(desc, substring(order.by, 2L), order.by)

  if (anyDuplicated(cols))
    .abort(c("{.arg order.by} names the column{?s} {.field {unique(cols[duplicated(cols)])}} more than once.",
             "i" = "A second key on the same column cannot break a tie the first did not."))
  unknown <- setdiff(cols, names(df))
  if (length(unknown))
    .summaryAbortUnknownColumn("order.by", unknown, df)
  bad <- cols[!vapply(df[cols], function(v) is.atomic(v) || is.factor(v), logical(1))]
  if (length(bad))
    .abort(c("{.arg order.by} cannot sort on the column{?s} {.field {bad}}.",
             "i" = "Ordering keys must be single values per deployment."))

  Map(function(cc, dd) {
    k <- as.numeric(xtfrm(df[[cc]]))
    if (dd) k <- -k
    k[is.na(k)] <- Inf                      # missing sinks to the bottom whichever direction was asked
    k
  }, cols, desc)
}

#' One `mean +/- error` footer row over a set of deployments.
#'
#' Shared by the ungrouped footer and the per-group ones, so the two cannot drift apart. Where the error
#' is not finite - a group of one, or a column with a single non-missing value - the cell carries the
#' mean alone rather than a mean beside an empty interval.
#' @keywords internal
#' @noRd
.summaryFooterRow <- function(sub, agg_cols, prec_of, errfun, pm, err_stat, cols) {
  foot <- stats::setNames(rep(NA_character_, length(cols)), cols)
  for (nm in agg_cols) {
    m <- mean(sub[[nm]], na.rm = TRUE)
    if (is.finite(m)) {
      e <- errfun(sub[[nm]])
      foot[nm] <- if (is.finite(e))
        sprintf(paste0("%.", prec_of(nm), "f ", pm, " %.", prec_of(nm), "f"), m, e)
      else sprintf(paste0("%.", prec_of(nm), "f"), m)
    }
  }
  foot[["id"]] <- paste0("mean ", pm, " ", err_stat)
  as.data.frame(as.list(foot), stringsAsFactors = FALSE, check.names = FALSE)
}

#' Format a nautilus_summary for display or export
#'
#' @description
#' Renders a `nautilus_summary` as a character data frame ready for display, reporting or export:
#' numeric values rounded to a per-metric precision, datetimes written as text, and missing values
#' shown as `"-"`.
#'
#' Columns can keep their internal names or take publication headers, and a display-only
#' `mean +/- error` row can be appended for the cohort as a whole or for each group of deployments.
#'
#' The result is the table the `print` method renders, returned as an object, so the same figures a
#' reader sees on the console are what reach a report or a file.
#'
#' @param x A `nautilus_summary` object, from [summarizeTagData()].
#' @param style Column-name style. `"internal"` (default) keeps the snake_case names used throughout
#'   the API; `"report"` uses publication-ready headers (`depth_max` becomes "Max depth (m)");
#'   `"concise"` abbreviates those for width-constrained tables ("Max depth (m)" becomes "Max depth").
#'   Values and layout are identical across styles - only the names differ. Covariate columns from
#'   `extra.metadata` keep their own names, lightly prettified.
#' @param datetime.format Format for the `record_start` and `record_end` columns, passed to
#'   [base::strftime()]. Default `"%d/%b/%Y %H:%M"`, e.g. `01/Jan/2020 00:00`.
#' @param include.summary.row Whether to append the display-only `mean +/- error` row (default
#'   `TRUE`, matching the console). Ungrouped, it appears only where there is more than one deployment
#'   to average; with `group.by`, each group gets its own. Set `FALSE` for a pure per-deployment table.
#' @param symbols Whether the rendered table may use typographic symbols: `"ascii"` (default) writes
#'   `+/-`, `deg C` and `m/s`; `"unicode"` writes the plus-minus, degree and superscript forms. ASCII
#'   is the default because this table is usually written to a file, and a spreadsheet opening a UTF-8
#'   CSV with no byte-order mark guesses the encoding - on macOS it guesses MacRoman and renders the
#'   degree sign as two characters. It also keeps the column names typeable from a script.
#' @param decimals Optional per-column override of the display precision, as a named numeric vector of
#'   decimal places - `c(video_duration_h = 1, depth_max = 0)`. Merged over the built-in precision, so
#'   naming one column leaves every other exactly as it was, and both the value and its
#'   `mean +/- error` cell follow the override. Named by the INTERNAL column names, not the rendered
#'   headers: a header belongs to a style, so an override keyed on one would quietly stop applying when
#'   the style changed. Pass a header by mistake and the error names the column to use instead.
#'   Default `NULL`.
#' @param order.by Optional row ordering, as a character vector of column names. A name prefixed with
#'   `-` sorts that column descending - `"-depth_max"` for deepest first - and several names sort
#'   nested, the first key breaking first: `c("sex", "-depth_max")`. Any column can be a key, of any
#'   type, so a cohort can be read chronologically (`"record_start"`), alphabetically (`"id"`) or by any
#'   metric. Named by the internal column name, as `decimals` is. Default `NULL`, which keeps the order
#'   the summary was built in - the study roster where one was supplied, otherwise the order the
#'   deployments arrived in.
#' @param group.by Optional column to group the rendering by - `"status"` to compare analysed against
#'   excluded deployments, or any categorical column in the table, such as a trait requested through
#'   `summarizeTagData(metadata = )`. Rows are ordered by group and each group gets its own
#'   `mean +/- error` row. Named by the internal column name, as `decimals` is. Default `NULL`, which
#'   renders the table ungrouped.
#' @param group.order Optional order for the groups themselves, as a character vector of values of the
#'   `group.by` column - `c("included", "excluded")`. Values it does not name keep their usual order
#'   behind the ones it does, so naming only the group that should lead is enough. A value that matches
#'   no group is an error rather than a silent no-op. Requires `group.by`. Default `NULL`.
#' @param ... Unused.
#'
#' @details
#' ## The summary row
#'
#' The row reports the mean and either the standard deviation or the standard error, whichever was
#' chosen when the summary was built. The statistic is a property of the object, inherited through
#' `error.stat` in [summarizeTagData()], not chosen again here - so the same table cannot describe its
#' spread two different ways in two different renderings.
#'
#' Only numeric columns are averaged, and not all of them: the per-tag sampling rate and the tagging and
#' pop-up coordinates are left out, because a cross-deployment mean of those gives the centroid of the
#' study area, which is a real quantity but not the one a "mean" row in a deployment table is read as.
#'
#' Numeric biometric traits and `extra.metadata` covariates are averaged like any other metric. Where a
#' column should not be treated as continuous - an identifier, a code, a year - supply it as character
#' or factor rather than numeric, and it is left out of the row.
#'
#' A group of one deployment shows its mean without an error term, rather than a mean beside an empty
#' interval.
#'
#' ## Ordering the rows
#'
#' `order.by` sorts the deployments without rebuilding the summary, so a table can be re-read by depth,
#' by date or by animal at no cost. Deployments missing a value for a key sort last whichever direction
#' was asked for - an excluded deployment has no depth to be either the deepest or the shallowest - and
#' deployments a key cannot separate keep the order they came in, so the same call always renders the
#' same table.
#'
#' With `group.by`, ordering applies WITHIN each group: the group is always the first key, so no
#' ordering can split a group across the table. Use `group.order` to order the groups themselves.
#'
#' The `mean +/- error` rows are not ordered with the deployments. They are computed once the rows are
#' in their final order and appended to the group they describe, so each stays at the foot of its own
#' block under any `order.by`.
#'
#' ## Grouped tables
#'
#' With `group.by`, rows are ordered by group and each group gains its own summary row carrying that
#' group's value, so an exported grouped table stays self-describing: the rows are identifiable by the
#' `id` cell and attributable by the grouping column, with no string parsing. Deployments with no value
#' for the grouping column form their own trailing group rather than being dropped, and always trail:
#' "no value" is not a value `group.order` can place.
#'
#' The groups run in the first order that applies: `group.order`, then a factor column's own levels,
#' then - for `status` alone - analysed deployments ahead of excluded ones, since that is the emphasis
#' a cohort table is read with rather than an alphabetical accident. Anything else sorts naturally.
#'
#' Grouping changes only the rendering. The `nautilus_summary` itself is one row per deployment either
#' way, and `summarizeTagData()` takes neither a grouping nor an ordering argument: to make an order
#' permanent, reorder the object itself - `summary[order(summary$depth_max), ]` keeps its class and its
#' error statistic, and `format()` then renders it as it stands.
#'
#' ## Exporting
#'
#' The result is a rectangle - one row per deployment plus one summary row per group - and carries no
#' blank rows, so it can be written straight out:
#'
#' ```
#' write.csv(format(summary, style = "report"), "summary.csv", row.names = FALSE)
#' ```
#'
#' The blank line that separates groups on the console is inserted when printing, from an attribute the
#' file never sees, because an empty record reads as a malformed row in a spreadsheet or on re-import.
#'
#' @return A character `data.frame`: one row per deployment, plus the display-only summary rows where
#'   `include.summary.row` asked for them, and a zero-row frame for an empty summary. Where `group.by`
#'   was used, the group each row belongs to travels as the `"summary.groups"` attribute, which the
#'   `print` method uses to break the table visually and which `write.csv()` never writes.
#'
#' @seealso [summarizeTagData()] for the object being formatted; [metadataColumns()] for the metadata
#'   vocabulary a grouping column may come from.
#'
#' @examples
#' \dontrun{
#' # The internal names, as the console shows them.
#' format(summary)
#'
#' # A publication table, with typographic symbols and two precisions overridden.
#' format(summary, style = "report", symbols = "unicode",
#'        decimals = c(depth_max = 0, video_duration_h = 1))
#'
#' # Deepest deployment first; the mean +/- sd row stays at the foot of the table.
#' format(summary, order.by = "-depth_max")
#'
#' # Chronological, then alphabetical where two tags went out the same day.
#' format(summary, order.by = c("record_start", "id"))
#'
#' # Analysed against excluded deployments, each with its own mean +/- sd row.
#' format(summary, style = "report", group.by = "status")
#'
#' # Females first, and the longest record at the top of each group.
#' format(summary, group.by = "sex", group.order = "F", order.by = "-record_duration_h")
#'
#' # Per-deployment rows only, with no summary row.
#' format(summary, include.summary.row = FALSE)
#' }
#' @exportS3Method format nautilus_summary

format.nautilus_summary <- function(x, style = c("internal", "report", "concise"),
                                    datetime.format = "%d/%b/%Y %H:%M", include.summary.row = TRUE,
                                    symbols = c("ascii", "unicode"), decimals = NULL,
                                    order.by = NULL, group.by = NULL, group.order = NULL, ...) {
  style <- match.arg(style)
  symbols <- match.arg(symbols)
  .assert_string(datetime.format, "datetime.format")
  df <- as.data.frame(x)
  # A summary with no columns at all carries nothing to validate an argument against, so every name
  # would be "unknown" - the one case where silence beats a misleading error.
  if (ncol(df) == 0) return(data.frame())

  ## ---- ordering and grouping ---------------------------------------------------------------------
  # Both resolved here, before the display table is built, so the character rows and the numeric rows
  # the footers are computed from stay in step - and validated BEFORE the empty-table exit below, so a
  # mistyped column is reported on a cohort where every deployment was excluded rather than ignored.
  grouped <- !is.null(group.by) && !isFALSE(group.by)
  if (grouped) {
    .assert_string(group.by, "group.by")
    if (!group.by %in% names(df))
      .abort(c("{.arg group.by} does not name a column of the summary: {.val {group.by}}.",
               "i" = "Available columns: {.val {names(df)}}."))
    group.order <- .assert_group_order(group.order, df[[group.by]])
    # `status` is a two-value vocabulary this package writes, not an arbitrary label, so it has a
    # reading order. An explicit group.order still wins, and so does a factor: making the column a
    # factor is itself a statement about the order, and overriding it here would ignore the caller.
    if (is.null(group.order) && identical(group.by, "status") && !is.factor(df[[group.by]]))
      group.order <- .summaryStatusOrder()
  } else if (!is.null(group.order)) {
    .abort(c("{.arg group.order} was supplied without {.arg group.by}.",
             "i" = "There are no groups to order until {.arg group.by} names a column."))
  }
  keys <- .summarySortKeys(order.by, df)
  dec  <- .assert_decimals(decimals, df)
  if (nrow(df) == 0) return(data.frame())

  grp <- if (grouped) .summaryGroupFactor(df[[group.by]], group.order) else NULL
  if (grouped || length(keys)) {
    # The group is always the FIRST key, so `order.by` sorts deployments WITHIN their group and can
    # never split one in two. The trailing sequence pins ties to the incoming order, which keeps a
    # rendering reproducible even where the keys cannot separate two deployments.
    ord <- do.call(order, c(if (grouped) list(as.integer(grp)), keys, list(seq_len(nrow(df)))))
    df <- df[ord, , drop = FALSE]
    if (grouped) grp <- grp[ord]
  }

  err_stat <- attr(x, "error.stat") %||% "sd"
  # ASCII by default, and NOT gated on cli::is_utf8_output(). That gate asks whether the TERMINAL can
  # render a glyph, which is the right question for print() and the wrong one for a value headed to a
  # file: the same script, data and package version wrote different CSV bytes depending on whether the
  # session had a UTF-8 locale, which is not reproducible output. It also gated only the plus-minus, so
  # a non-UTF-8 terminal still received a degree sign in the header next to a "+/-" in the body.
  pm <- if (identical(symbols, "unicode")) "\u00b1" else "+/-"
  errfun <- if (err_stat == "se") function(v) stats::sd(v, na.rm = TRUE) / sqrt(sum(is.finite(v)))
            else function(v) stats::sd(v, na.rm = TRUE)

  # fixed, predictable display precision per metric (default 2 dp for anything unlisted)
  prec_map <- c(record_duration_h = 1, sampling_hz = 0,
                deploy_lon = 4, deploy_lat = 4, popup_lon = 4, popup_lat = 4, video_duration_h = 2,
                depth_mean = 1, depth_max = 1, temp_mean = 1, temp_min = 1, temp_max = 1,
                vedba_mean = 3, odba_mean = 3, tbf_mean = 2, pct_swimming = 1, speed_mean = 2, speed_max = 2,
                descent_rate_max = 2, ascent_rate_max = 2, n_samples = 0, n_positions = 0,
                n_dives = 0, dive_duration_median_min = 1, dive_duration_max_min = 1,
                dive_depth_median_m = 1, dive_depth_max_m = 1,
                dives_incomplete = 0, dives_truncated = 0, dives_gapped = 0)
  # User overrides MERGE over the defaults rather than replacing them, so naming one column leaves every
  # other column - and the 2 dp fallback for traits and covariates - exactly as it was.
  prec_map[names(dec)] <- dec
  prec_of <- function(nm) { p <- unname(prec_map[nm]); if (is.na(p)) 2L else as.integer(p) }

  num_cols <- names(df)[vapply(df, is.numeric, logical(1))]
  # columns where a cross-individual mean is meaningless: the per-tag acquisition constant, and the
  # tagging coordinates - averaging those gives the centroid of the study area, which is a real
  # quantity but not the one a "mean +/- sd" row in a deployment table is read as.
  agg_cols <- setdiff(num_cols, c("sampling_hz", "deploy_lon", "deploy_lat", "popup_lon", "popup_lat"))

  # character display table: datetimes formatted, numerics rounded to their precision
  disp <- as.data.frame(lapply(names(df), function(nm) {
    col <- df[[nm]]
    if (inherits(col, "POSIXt")) format(col, datetime.format, tz = "UTC")
    else if (nm %in% num_cols) ifelse(is.na(col), NA_character_, sprintf(paste0("%.", prec_of(nm), "f"), col))
    else as.character(col)
  }), stringsAsFactors = FALSE)
  names(disp) <- names(df)

  # Display-only mean +/- error footers. Ungrouped, one over the whole cohort, and only where there is
  # more than one deployment to average. Grouped, one per group - including a group of one, which shows
  # its mean alone: dropping it would make the groups look inconsistent rather than sparse.
  row_grp <- if (is.null(grp)) NULL else as.character(grp)
  if (isTRUE(include.summary.row)) {
    if (is.null(grp)) {
      if (nrow(df) > 1)
        disp <- rbind(disp, .summaryFooterRow(df, agg_cols, prec_of, errfun, pm, err_stat, names(df)))
    } else {
      out <- disp[0, , drop = FALSE]; tag <- character(0)
      for (lv in levels(grp)) {
        idx <- which(grp == lv)
        if (!length(idx)) next
        f <- .summaryFooterRow(df[idx, , drop = FALSE], agg_cols, prec_of, errfun, pm, err_stat,
                               names(df))
        # the footer carries its own group value, so an exported table stays self-describing: footers
        # are identifiable by the id cell and attributable by the grouping column, with no parsing
        if (!identical(group.by, "id")) f[[group.by]] <- lv
        out <- rbind(out, disp[idx, , drop = FALSE], f)
        tag <- c(tag, rep(lv, length(idx) + 1L))
      }
      disp <- out; row_grp <- tag
    }
  }
  rownames(disp) <- NULL
  disp[is.na(disp)] <- "-"
  if (style != "internal") names(disp) <- .summaryHeaders(names(disp), style)
  if (identical(symbols, "ascii")) names(disp) <- .foldSymbols(names(disp))
  # Which group each OUTPUT row belongs to, for print() to break on. An attribute rather than a blank
  # separator row: `format()` is the documented export route, and an empty record reads as a malformed
  # row in a spreadsheet or on re-import. Attributes do not reach write.csv() at all.
  if (!is.null(row_grp)) attr(disp, "summary.groups") <- row_grp
  disp
}

#' Replace the typographic symbols a header may carry with ASCII spellings.
#'
#' Applied to headers on the way out of `format()` rather than kept out of the dictionaries, so the
#' dictionaries stay readable and one function owns every substitution. A degree sign in a column NAME
#' is the worst of these: besides surviving no encoding guess, it makes the column awkward to reference
#' - `x[["Mean temp. (deg C)"]]` can be typed on any keyboard and pasted into a script that must remain
#' ASCII, the degree-sign spelling cannot.
#' @keywords internal
#' @noRd
.foldSymbols <- function(s) {
  s <- gsub("\u00b0C", "deg C", s, fixed = TRUE)
  s <- gsub("m s\u207b\u00b9", "m/s", s, fixed = TRUE)
  s <- gsub("(\u00b0)", "(deg)", s, fixed = TRUE)   # a bare unit, not a value: no leading space
  s <- gsub("\u00b0", " deg", s, fixed = TRUE)
  s <- gsub("\u00b1", "+/-", s, fixed = TRUE)
  s <- gsub("\u207b\u00b9", "^-1", s, fixed = TRUE)
  s
}

#' The deployment-metadata fields the summary can surface, declared ONCE.
#'
#' Each entry says where the field lives on a tag's own metadata AND which column of a
#' `nautilus_deployments` roster carries the same thing. Both readers walk this list, which is what
#' makes a deployment that never produced data get exactly the columns a processed one gets: the
#' alternative - two hand-written lists - is why a non-recovered tag used to come back with four fields
#' out of thirty and no tagging date, when the roster had known it all along.
#'
#' `tag_format` remains roster-side. Recovery time is stored separately from pop-up time: a physical
#' recovery need not be the detachment event, and neither is inferred from the sensor recording span.
#' @keywords internal
#' @noRd
.summaryMetaFields <- function() list(
  deploy_datetime = list(get = function(m) m$deployment$datetime,        roster = "deploy_datetime", type = "time"),
  deploy_site     = list(get = function(m) m$deployment$site,            roster = "deploy_site",     type = "chr"),
  deploy_lon      = list(get = function(m) m$deployment$lon,             roster = "deploy_lon",      type = "num"),
  deploy_lat      = list(get = function(m) m$deployment$lat,             roster = "deploy_lat",      type = "num"),
  recovery_datetime = list(get = function(m) m$deployment$recovery_datetime, roster = "recovery_datetime", type = "time"),
  popup_datetime  = list(get = function(m) m$deployment$popup_datetime,  roster = "popup_datetime",  type = "time"),
  popup_lon       = list(get = function(m) m$deployment$popup_lon,       roster = "popup_lon",       type = "num"),
  popup_lat       = list(get = function(m) m$deployment$popup_lat,       roster = "popup_lat",       type = "num"),
  deployment_type = list(get = function(m) m$deployment$deployment_type, roster = "deployment_type", type = "chr"),
  attachment_site = list(get = function(m) m$deployment$attachment_site, roster = "attachment_site", type = "chr"),
  package_id      = list(get = function(m) m$tag$package_id,             roster = "package_id",      type = "chr"),
  logger_id       = list(get = function(m) m$tag$logger_id,              roster = "logger_id",       type = "chr"),
  axis_config     = list(get = function(m) m$tag$axis_config,            roster = "axis_config",     type = "chr"))

#' The keyword shorthands for `metadata =`.
#' @keywords internal
#' @noRd
.summaryMetaSets <- function() list(
  none     = character(0),
  standard = c("deploy_datetime", "deploy_site", "deploy_lon", "deploy_lat"),
  all      = setdiff(names(.summaryMetaFields()), "attachment_site"))   # already in the identity block

#' Resolve `metadata =` into the fields and traits to emit.
#'
#' Returns `traits = NA_character_` for "every trait the cohort happens to carry" (the keyword forms)
#' and an explicit character vector when the caller named them, which is the escape hatch that pins the
#' schema across cohorts that recorded different traits.
#' @keywords internal
#' @noRd
.summaryResolveMetadata <- function(metadata) {
  if (!is.character(metadata) || !length(metadata) || anyNA(metadata))
    .abort(c("{.arg metadata} must be a character vector with no {.val NA}.",
             "i" = "One of {.val none}, {.val standard}, {.val all}, or field/trait names."))
  sets  <- .summaryMetaSets()
  known <- names(.summaryMetaFields())
  if (length(metadata) == 1L && metadata %in% names(sets))
    return(list(fields = sets[[metadata]],
                traits = if (identical(metadata, "none")) character(0) else NA_character_))
  hit <- intersect(metadata, names(sets))
  if (length(hit))
    .abort(c("{.arg metadata} mixes the keyword{?s} {.val {hit}} with field names.",
             "i" = "Pass a single keyword, or list the fields and traits you want."))
  # anything not a known field is taken to name a trait - traits are user-defined at import, so the
  # package cannot hold a vocabulary for them
  list(fields = known[known %in% metadata], traits = setdiff(metadata, known))
}

#' Read the requested metadata fields off one tag's metadata.
#' @keywords internal
#' @noRd
.summaryMetaRow <- function(meta, fields, traits) {
  spec <- .summaryMetaFields()
  cast <- function(v, type) switch(type,
    time = { v <- v %||% NA; if (length(v) != 1 || !inherits(v, "POSIXt")) .POSIXct(NA_real_, tz = "UTC") else v },
    num  = { v <- .asNumericSafe(v %||% NA_real_); if (length(v) != 1) NA_real_ else v },
    { v <- v %||% NA_character_; if (length(v) != 1) NA_character_ else as.character(v) })
  out <- lapply(fields, function(f) cast(spec[[f]]$get(meta), spec[[f]]$type))
  names(out) <- fields
  bio <- meta$biometrics %||% list()
  # Only traits this tag actually carries. A requested-but-absent one is NOT filled in here: leaving the
  # column off makes "no deployment carried it" visible once, after binding, where it can be reported -
  # emitting NA per row instead made a typo indistinguishable from a trait nobody recorded.
  keep <- if (length(traits) == 1L && is.na(traits)) names(bio) else intersect(traits, names(bio))
  for (tn in keep) {
    v <- bio[[tn]]
    if (is.null(v) || length(v) != 1) next
    out[[tn]] <- if (is.numeric(v) || is.logical(v)) v else as.character(v)
  }
  out
}

#' Publication-ready column headers for a nautilus_summary (used by format(style = "report"/"concise")).
#'
#' Maps the internal snake_case names to human-readable headers with units - full ("report") or
#' abbreviated ("concise", for width-constrained tables). Unmapped columns (e.g. `extra.metadata`
#' covariates) fall back to a light "Sentence case" prettifier, so covariates that are already readable
#' pass through largely unchanged.
#' @keywords internal
#' @noRd
.summaryHeaders <- function(cols, style = "report") {
  report <- c(
    id = "ID", animal_id = "Animal ID",
    tag_model = "Tag model", tag_type = "Tag type", attachment_site = "Attachment site",
    status = "Status", status_reason = "Exclusion reason", processing_status = "Processing status",
    deploy_datetime = "Tagging date", deploy_site = "Tagging site",
    deploy_lon = "Tagging longitude (\u00b0)",
    deploy_lat = "Tagging latitude (\u00b0)", popup_datetime = "Pop-up date",
    popup_lon = "Pop-up longitude (\u00b0)", popup_lat = "Pop-up latitude (\u00b0)",
    deployment_type = "Deployment type", package_id = "Package ID", logger_id = "Logger ID",
    axis_config = "Axis configuration", video_duration_h = "Video recorded (h)",
    record_start = "Record start", record_end = "Record end",
    record_duration_h = "Recording duration (h)", n_samples = "Samples (n)", sampling_hz = "Sampling rate (Hz)",
    depth_mean = "Mean depth (m)", depth_max = "Max depth (m)",
    temp_mean = "Mean temp. (\u00b0C)", temp_min = "Min temp. (\u00b0C)", temp_max = "Max temp. (\u00b0C)",
    vedba_mean = "Mean VeDBA (g)", odba_mean = "Mean ODBA (g)",
    tbf_mean = "Mean tail-beat freq. (Hz)", tbf_method = "TBF backend", pct_swimming = "Time swimming (%)", paddle_wheel = "Paddle wheel",
    speed_mean = "Mean speed (m/s)", speed_max = "Max speed (m/s)",
    descent_rate_max = "Max descent rate (m/s)", ascent_rate_max = "Max ascent rate (m/s)",
    n_positions = "Positions (n)",
    n_dives = "Dives (n)", dive_duration_median_min = "Median dive duration (min)",
    dive_duration_max_min = "Max dive duration (min)", dive_depth_median_m = "Median dive depth (m)",
    dive_depth_max_m = "Max dive depth (m)", dives_incomplete = "Incomplete dives (n)",
    dives_truncated = "Boundary-truncated dives (n)", dives_gapped = "Gap-interrupted dives (n)")
  concise <- c(
    id = "ID", animal_id = "Animal",
    tag_model = "Tag model", tag_type = "Tag type", attachment_site = "Attach. site",
    status = "Status", status_reason = "Reason", processing_status = "Processing",
    deploy_datetime = "Tagged", deploy_site = "Site",
    deploy_lon = "Lon (\u00b0)", deploy_lat = "Lat (\u00b0)",
    popup_datetime = "Pop-up", popup_lon = "Pop-up lon (\u00b0)", popup_lat = "Pop-up lat (\u00b0)",
    deployment_type = "Deploy. type", package_id = "Package", logger_id = "Logger",
    axis_config = "Axis config", video_duration_h = "Video (h)",
    record_start = "Rec. start", record_end = "Rec. end",
    record_duration_h = "Duration (h)", n_samples = "Samples (n)", sampling_hz = "Rate (Hz)",
    depth_mean = "Mean depth (m)", depth_max = "Max depth (m)",
    temp_mean = "Mean temp. (\u00b0C)", temp_min = "Min temp. (\u00b0C)", temp_max = "Max temp. (\u00b0C)",
    vedba_mean = "Mean VeDBA (g)", odba_mean = "Mean ODBA (g)",
    tbf_mean = "Mean TBF (Hz)", tbf_method = "TBF backend", pct_swimming = "Swimming (%)", paddle_wheel = "Paddle wheel",
    speed_mean = "Mean speed (m s\u207b\u00b9)", speed_max = "Max speed (m s\u207b\u00b9)",
    descent_rate_max = "Max descent (m s\u207b\u00b9)", ascent_rate_max = "Max ascent (m s\u207b\u00b9)",
    n_positions = "Positions (n)",
    n_dives = "Dives (n)", dive_duration_median_min = "Med. dive dur. (min)",
    dive_duration_max_min = "Max dive dur. (min)", dive_depth_median_m = "Med. dive depth (m)",
    dive_depth_max_m = "Max dive depth (m)", dives_incomplete = "Incompl. dives (n)",
    dives_truncated = "Truncated dives (n)", dives_gapped = "Gapped dives (n)")
  dict <- if (identical(style, "concise")) concise else report
  dict <- c(dict, oxygen_n = "Dissolved oxygen observations (n)", oxygen_mean = "Mean oxygen (\u00b5mol/L)",
            oxygen_min = "Min oxygen (\u00b5mol/L)", oxygen_max = "Max oxygen (\u00b5mol/L)",
            oxygen_sat_n = "Oxygen saturation observations (n)", oxygen_sat_mean = "Mean saturation (% air sat.)",
            oxygen_sat_min = "Min saturation (% air sat.)", oxygen_sat_max = "Max saturation (% air sat.)")
  out <- unname(dict[cols])
  miss <- is.na(out)
  if (any(miss)) out[miss] <- vapply(cols[miss], function(s) {
    s <- gsub("_", " ", s); paste0(toupper(substring(s, 1, 1)), substring(s, 2))
  }, character(1))
  out
}

#' Print method for a nautilus_summary
#'
#' Renders the formatted table (via \code{\link[=format.nautilus_summary]{format}}) plus a one-line
#' banner; for more than one deployment the formatted table carries a display-only `mean +/- error` row.
#' The underlying object stays numeric/POSIXct - this only affects what is shown. To export the formatted
#' table, use `format(x)` (e.g. `write.csv(format(x), file, row.names = FALSE)`).
#' @param x A `nautilus_summary` object.
#' @param ... Passed to \code{\link[=format.nautilus_summary]{format}}, so the display can be tuned in
#'   place - `print(x, decimals = c(video_duration_h = 1))` - before settling on an export.
#' @return `x`, invisibly. Called for the printed output.
#' @exportS3Method print nautilus_summary

print.nautilus_summary <- function(x, ...) {
  df <- as.data.frame(x)
  if (nrow(df) == 0) { cat("<nautilus_summary> 0 deployments\n"); return(invisible(x)) }
  # The console IS the right place to ask what the terminal can render - and to ask it ONCE, for the
  # banner and the table together. Gating only the banner left a "+/-" beside a header still carrying a
  # degree sign on a terminal cli had just declared incapable of UTF-8.
  uni <- cli::is_utf8_output()
  pm <- if (uni) "\u00b1" else "+/-"
  err_stat <- attr(x, "error.stat") %||% "sd"
  fmt <- format(x, symbols = if (uni) "unicode" else "ascii", ...)
  rg  <- attr(fmt, "summary.groups")
  gb  <- list(...)$group.by

  banner <- if (!is.null(rg) && !is.null(gb))
    sprintf(" (grouped by %s; one mean %s %s row per group)", gb, pm, err_stat)
  else if (nrow(df) > 1) sprintf(" (final row: mean %s %s)", pm, err_stat) else ""
  cat(sprintf("<nautilus_summary> %d deployment%s%s\n", nrow(df), if (nrow(df) != 1) "s" else "",
              banner))

  # The blank line between groups is inserted HERE, at render time, rather than returned by format():
  # a reader wants the break, an exported file does not want an empty record.
  if (!is.null(rg) && length(rg) == nrow(fmt) && length(unique(rg)) > 1L) {
    txt <- utils::capture.output(print(fmt, row.names = FALSE))
    hdr <- length(txt) - nrow(fmt)                       # header lines precede the body
    brk <- which(rg[-length(rg)] != rg[-1])              # last row of each group but the final one
    for (i in rev(brk)) txt <- append(txt, "", after = hdr + i)
    writeLines(txt)                                      # terminates each line, and adds none
  } else {
    print(fmt, row.names = FALSE)
  }
  invisible(x)
}

#######################################################################################################
#######################################################################################################
#######################################################################################################


#' The dive block's column names, in the documented order. Declared once so the block can be told apart
#' from a biometric trait, both of which are absent from the base template.
#' @keywords internal
#' @noRd
.summaryDiveCols <- function()
  c("n_dives", "dive_duration_median_min", "dive_duration_max_min", "dive_depth_median_m",
    "dive_depth_max_m", "dives_incomplete", "dives_truncated", "dives_gapped")

#' The order the summary table is presented in, declared as blocks.
#'
#' A deployment table is read as a narrative - which deployment, on which animal, with which tag, put
#' out where and when, what record came back and whether it was kept, how much data there is, what the
#' animal experienced, what it did - and the columns are ordered to follow it. Declared here rather
#' than assembled incrementally, because the order previously fell out of the sequence in which blocks
#' happened to be cbind-ed and appended, which put `status_reason` thirty columns from `status` and the
#' external covariates ahead of the animal they describe.
#'
#' Anything not named here keeps its relative order and trails the block it follows, so a column added
#' later appears rather than disappearing.
#' @keywords internal
#' @noRd
.summaryBlocks <- function() list(
  identity = c("id", "animal_id"),
  animal   = character(0),                    # declared traits + extra.metadata covariates, filled in
  tag      = c("tag_model", "tag_type", "attachment_site", "paddle_wheel"),
  deploy   = character(0),                    # the requested metadata fields, in vocabulary order
  record   = c("record_start", "record_end", "record_duration_h", "status", "status_reason", "processing_status"),
  coverage = c("n_samples", "sampling_hz", "n_positions", "video_duration_h"),
  habitat  = c("depth_mean", "depth_max", "temp_mean", "temp_min", "temp_max", .summaryOxygenCols()),
  movement = c("vedba_mean", "odba_mean", "tbf_mean", "tbf_method", "pct_swimming",
               "speed_mean", "speed_max", "descent_rate_max", "ascent_rate_max"),
  dives    = .summaryDiveCols())

#' Put every column in its block, materialising the ones an argument asked for.
#'
#' `rbindlist(fill = TRUE)` unions the columns of a ragged cohort, so a trait first seen on deployment
#' seventeen lands wherever it lands, and two calls on the same animals must not produce differently
#' ordered tables. Explicitly named traits are also MATERIALISED when no deployment carried them, which
#' is what lets two cohorts that recorded different traits still bind together.
#' @keywords internal
#' @noRd
.summaryOrderMeta <- function(tbl, meta.req, covariates = character(0)) {
  fields <- meta.req$fields
  traits <- meta.req$traits
  blocks <- .summaryBlocks()
  known  <- unlist(blocks, use.names = FALSE)
  if (length(traits) == 1L && is.na(traits)) {
    # Whatever the cohort carried. Inferred by exclusion, so everything the summary itself produces has
    # to be excluded - the declared blocks AND the metadata fields, which are not traits.
    traits <- setdiff(names(tbl), c(known, fields, covariates))
  } else {
    # Named but carried by no deployment. The column is still created - that is the whole point of
    # naming traits explicitly - but a silent all-NA column is indistinguishable from a typo, and the
    # package cannot hold a vocabulary for user-declared traits to check the spelling against.
    absent <- setdiff(traits, names(tbl))
    for (tn in absent) tbl[[tn]] <- NA
    if (length(absent))
      warning(sprintf("summarizeTagData: no deployment carries the requested trait(s) %s - column(s) added as all-NA (check the spelling, or metadataColumns(traits = ) at import).",
                      paste(sprintf("'%s'", absent), collapse = ", ")), call. = FALSE)
  }
  # Requested FIELDS are materialised whether or not any deployment carried them, so column presence
  # follows the argument and nothing else - the fixed-schema promise. Without this an all-excluded
  # cohort came back with no metadata columns for .completeRoster() to fill.
  spec <- .summaryMetaFields()
  for (f in setdiff(fields, names(tbl)))
    tbl[[f]] <- switch(spec[[f]]$type,
                       time = .POSIXct(rep(NA_real_, nrow(tbl)), tz = "UTC"),
                       num  = rep(NA_real_, nrow(tbl)),
                       rep(NA_character_, nrow(tbl)))

  blocks$animal <- c(traits, covariates)
  blocks$deploy <- fields
  ord <- unlist(blocks, use.names = FALSE)
  ord <- intersect(ord, names(tbl))
  tbl[, c(ord, setdiff(names(tbl), ord)), drop = FALSE]
}

#' Validate a `video.metadata` table (the getVideoMetadata() contract this function relies on).
#' @keywords internal
#' @noRd
.assert_video_metadata <- function(v, video.window) {
  if (is.null(v)) return(invisible(NULL))
  if (!is.data.frame(v))
    .abort("{.arg video.metadata} must be a data frame as returned by {.fn getVideoMetadata}.")
  fields <- if (video.window == "raw") "duration" else c("start", "end")
  miss <- setdiff(c("ID", fields), names(v))
  if (length(miss))
    .abort(c("{.arg video.metadata} is missing the column{?s} {.field {miss}}.",
             "i" = "Pass the table {.fn getVideoMetadata} returns, unaggregated."))
  if (video.window == "raw") {
    if (!is.numeric(v[["duration"]]))
      .abort("{.field duration} in {.arg video.metadata} must be numeric (seconds).")
  } else {
    for (field in fields) {
      x <- v[[field]]
      # read.csv() types a column containing only missing timestamps as logical.
      if (!inherits(x, "POSIXct") && !is.character(x) && !(is.logical(x) && all(is.na(x))))
        .abort("{.field {field}} in {.arg video.metadata} must be POSIXct or UTC timestamp text.")
    }
  }
  invisible(NULL)
}

#' Attach raw file durations or video coverage within the processed record, in hours.
#' @keywords internal
#' @noRd
.attachVideoDuration <- function(tbl, video.metadata, video.window) {
  if (is.null(video.metadata) || !nrow(tbl)) return(tbl)
  ids <- as.character(video.metadata[["ID"]])
  if (video.window == "raw") {
    secs <- .asNumericSafe(video.metadata[["duration"]])
    ok <- !is.na(ids) & is.finite(secs)
    total <- if (any(ok)) tapply(secs[ok], ids[ok], sum) else numeric(0)
    tbl$video_duration_h <- unname(as.numeric(total[match(tbl$id, names(total))]) / 3600)
    found <- names(total)
  } else {
    tbl$video_duration_h <- .videoCoverageHours(tbl, video.metadata, ids)
    found <- ids
  }
  if (!any(tbl$id %in% found))
    warning("summarizeTagData: no 'video.metadata' ID matches any deployment - video_duration_h is all NA (check the ID values).",
            call. = FALSE)
  tbl
}

#' Measure the union of the video clips clipped to each processed record window.
#' @keywords internal
#' @noRd
.videoCoverageHours <- function(tbl, video.metadata, ids) {
  clips <- split(seq_along(ids), ids)
  group <- match(tbl$id, names(clips))
  from <- as.numeric(tbl$record_start)
  to <- as.numeric(tbl$record_end)
  has_window <- !is.na(group) & is.finite(from) & is.finite(to) & to >= from

  start <- .videoTimestampSeconds(video.metadata[["start"]])
  end <- .videoTimestampSeconds(video.metadata[["end"]])
  invalid <- !is.finite(start) | !is.finite(end) | end < start
  invalid_ids <- intersect(tbl$id[has_window], ids[invalid])
  .warn_grouped("summarizeTagData() set {.field video_duration_h} to NA for missing or invalid clip timestamps.",
                invalid_ids, style = "inline")

  hours <- rep(NA_real_, nrow(tbl))
  for (i in which(has_window & !tbl$id %in% invalid_ids)) {
    rows <- clips[[group[i]]]
    windows <- .mergeTimeIntervals(pmax(start[rows], from[i]), pmin(end[rows], to[i]))
    hours[i] <- sum(windows$end - windows$start) / 3600
  }
  hours
}

#' Read video timestamps without truncating fractional seconds or ignoring trailing text.
#' @keywords internal
#' @noRd
.videoTimestampSeconds <- function(x) {
  if (!is.character(x)) return(as.numeric(x))
  x <- trimws(x)
  date <- "[0-9]{4}-[0-9]{2}-[0-9]{2}"
  date_only <- grepl(paste0("^", date, "$"), x)
  # write.csv() can emit a date alone for a column of midnight instants.
  if (any(date_only)) x[date_only] <- paste(x[date_only], "00:00:00")
  clock <- " ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]+)?"
  x[!grepl(paste0("^", date, clock, "$"), x)] <- NA_character_
  as.numeric(as.POSIXct(x, format = "%Y-%m-%d %H:%M:%OS", tz = "UTC"))
}

#' Fill the record window of a deployment that filterDeploymentData() detected and then rejected.
#'
#' A deployment excluded for being shorter than `min.deployment.hours` is not a deployment nothing is
#' known about: a window WAS found, and the reason it was dropped is precisely that the window was
#' short. Reporting it as a bare "excluded" with no times throws away the one number that justifies the
#' decision. So its `record_start`, `record_end` and `record_duration_h` are filled from the exclusions
#' table, and `status_reason` says which rule set it aside.
#'
#' Only ever writes into rows whose metrics are absent - a deployment that survived filtering owns its
#' record window, and an exclusions table left over from an earlier run must not overwrite it.
#' @keywords internal
#' @noRd
.attachExclusions <- function(tbl, exclusions) {
  if (is.null(exclusions) || !nrow(tbl)) return(tbl)
  # One row per deployment: where it left the pipeline. A deployment carrying rows from several stages
  # left at the earliest of them - the later ones are decisions taken in an older run, before an
  # upstream stage started excluding it.
  ex <- .exclusionsResolve(.exclusionsRead(exclusions))
  if (is.null(ex) || !nrow(ex)) return(tbl)

  # The log describes the data products on disk, and running a stage refreshes both together - so a row
  # left by a stage that has not re-run still describes the data that stage last wrote. The one genuine
  # conflict is a deployment that is excluded AND present in the data handed in, which means the two
  # came from different runs.
  present <- intersect(tbl$id[!is.na(tbl$record_start)], ex$id)
  if (length(present))
    warning(sprintf(paste0("summarizeTagData: %d deployment%s excluded in the log but present in the ",
                           "data (%s). The log and the data are from different runs."),
                    length(present), if (length(present) != 1L) "s are" else " is",
                    paste(utils::head(present, 5), collapse = ", ")), call. = FALSE)

  m <- match(tbl$id, as.character(ex$id))
  hit <- !is.na(m)
  if (!any(hit)) {
    warning("summarizeTagData: no 'exclusions' ID matches any deployment - nothing filled (check the ID values).",
            call. = FALSE)
    return(tbl)
  }
  if (!"status_reason" %in% names(tbl)) tbl$status_reason <- NA_character_
  tbl$status_reason[hit] <- as.character(ex$reason)[m[hit]]

  # never overwrite a deployment that has its own record: only a row with no window gets one
  fill <- hit & is.na(tbl$record_start)
  if (any(fill) && all(c("window_start", "window_end") %in% names(ex))) {
    tbl$record_start[fill] <- ex$window_start[m[fill]]
    tbl$record_end[fill]   <- ex$window_end[m[fill]]
    tbl$record_duration_h[fill] <- ex$window_hours[m[fill]]
  }
  tbl
}

#' Abort for an argument that named a column this summary does not have.
#'
#' Shared by every argument keyed on internal column names, so a caller who read a name off the
#' RENDERED table is pointed back at the column it came from rather than handed thirty valid names to
#' search. Headers are a property of the style - `video_duration_h` reads "Video recorded (h)" under
#' `report` and "Video (h)" under `concise` - so both dictionaries are consulted.
#'
#' This RAISES the error rather than returning a bullet for the caller to raise, because a cli message
#' is interpolated in the frame that throws it: a hint carrying `{hits}` composed here and thrown from
#' `format()` would find nothing of that name to substitute.
#' @param arg The argument name to blame.
#' @param unknown The names that matched no column.
#' @param df The table being formatted.
#' @keywords internal
#' @noRd
.summaryAbortUnknownColumn <- function(arg, unknown, df) {
  hits <- unlist(lapply(c("report", "concise"), function(st) {
    h <- .foldSymbols(.summaryHeaders(names(df), st))
    stats::setNames(names(df), h)[intersect(unknown, h)]
  }))
  # the two styles share many headers verbatim ("Max depth (m)"), so the same suggestion arrives twice
  hits <- hits[!duplicated(names(hits))]
  hint <- if (length(hits))
    c("i" = "{.val {names(hits)}} {?is/are} a display header; use {.field {unname(hits)}}.")
  else
    c("i" = "Column names are the ones {.code format(x, style = \"internal\")} shows.")
  .abort(c("{.arg {arg}} names {cli::qty(length(unknown))}column{?s} not in this summary: {.val {unknown}}.",
           hint))
}

#' Validate `decimals =` and return it as a named integer vector (empty when nothing was asked for).
#'
#' Keyed on the INTERNAL column names, never the rendered headers, because a header is a property of
#' the style: `video_duration_h` reads "Video recorded (h)" under `report` and "Video (h)" under
#' `concise`, and `symbols = "ascii"` rewrites others again. An override keyed on what the table happens
#' to be called would silently stop applying the moment the style changed - not error, just quietly do
#' nothing, which is the worst way for a formatting argument to fail.
#'
#' That costs the caller some ergonomics, since the header is what they are looking at when they decide
#' a column needs another decimal place. So an unrecognised name is resolved BACK through the header
#' dictionaries by `.summaryAbortUnknownColumn()`: ask for `"Video (h)"` and the error names `video_duration_h`
#' rather than listing thirty valid columns.
#' @param df The table being formatted, so a name is checked against the columns that actually exist.
#' @keywords internal
#' @noRd
.assert_decimals <- function(decimals, df) {
  if (is.null(decimals)) return(stats::setNames(integer(0), character(0)))
  if (!is.numeric(decimals) || !length(decimals))
    .abort(c("{.arg decimals} must be a named numeric vector, e.g. {.code c(video_duration_h = 1)}.",
             "i" = "Use the column names {.code format(x, style = \"internal\")} shows."))
  nms <- names(decimals)
  if (is.null(nms) || any(!nzchar(nms)) || anyNA(nms))
    .abort(c("Every element of {.arg decimals} must be named after a column.",
             "i" = "e.g. {.code decimals = c(video_duration_h = 1, depth_max = 0)}"))
  if (anyNA(decimals) || any(!is.finite(decimals)) || any(decimals < 0) || any(decimals != trunc(decimals)))
    .abort("{.arg decimals} must be whole numbers of decimal places, zero or more.")
  if (anyDuplicated(nms))
    .abort("{.arg decimals} names the column{?s} {.field {unique(nms[duplicated(nms)])}} more than once.")

  unknown <- setdiff(nms, names(df))
  if (length(unknown))
    .summaryAbortUnknownColumn("decimals", unknown, df)
  bad <- nms[!vapply(df[nms], is.numeric, logical(1))]
  if (length(bad))
    .abort(c("{.arg decimals} sets a decimal place on the non-numeric column{?s} {.field {bad}}.",
             "i" = "Decimal places apply to numeric columns only."))
  stats::setNames(as.integer(decimals), nms)
}

#' Typed 0-row template defining the processing-summary columns (single source of the schema).
#' @keywords internal
#' @noRd
.processingSummaryTemplate <- function() {
  data.frame(id = character(0), tag_model = character(0), algorithm = character(0),
             median_pitch = numeric(0), median_roll = numeric(0),
             pitch_offset = numeric(0), pitch_r2 = numeric(0), roll_offset = numeric(0),
             coreg_corr = numeric(0),
             hard_iron_uT = numeric(0), heading_conf = character(0),
             mag_radcv = numeric(0), mag_dip_resid = numeric(0), declination = numeric(0),
             paddle_acceptance = numeric(0), paddle_failure = character(0),
             drift_status = character(0), drift_offset_m = numeric(0),
             drift_residual_m = numeric(0), drift_anchors = integer(0),
             hz_in = numeric(0), hz_out = numeric(0),
             n_in = integer(0), n_out = integer(0), flag = character(0),
             stringsAsFactors = FALSE)
}


#' Build one processing-summary row from a tag's stored metadata.
#' @keywords internal
#' @noRd
.processingSummaryRow <- function(x, fallback_id = NA_character_) {
  meta <- .getMeta(x)
  pr   <- .lastProcessingRecord(meta, "processTagData")
  dd   <- .lastProcessingRecord(meta, "depth_drift")
  num  <- function(v) if (is.null(v) || length(v) != 1L) NA_real_    else as.numeric(v)
  chr  <- function(v) if (is.null(v) || length(v) != 1L) NA_character_ else as.character(v)
  intg <- function(v) if (is.null(v) || length(v) != 1L) NA_integer_  else as.integer(v)
  # magnetometer QC accessor: prefer the APPLIED fit's value, fall back to the PROPOSED estimate's
  mqc  <- function(mcal, field) {
    a <- mcal$qc[[field]]; if (!is.null(a) && length(a) == 1L && !is.na(a)) return(a)
    if (!is.null(mcal$proposed)) mcal$proposed$qc[[field]] else NULL
  }
  off   <- if (!is.null(dd)) dd$outcome$offset_range_m else NULL
  flags <- c(if (isTRUE(pr$pitch_anomaly_detected)) "pitch",
             # an unusual MOUNT (reported on the estimate, corrected or not) is a different finding
             # from a roll RESIDUAL the correction failed to remove - keep them distinguishable
             if (isTRUE(pr$roll_mount_unusual))     "mount",
             if (isTRUE(pr$roll_anomaly_detected))  "roll")
  data.frame(
    id               = chr(meta$id %||% fallback_id),
    tag_model        = chr(meta$tag$model),
    algorithm        = chr(pr$orientation_algorithm),
    median_pitch     = num(pr$median_pitch_deg),
    median_roll      = num(pr$median_roll_deg),
    pitch_offset     = num(pr$pitch_offset_deg),
    pitch_r2         = num(pr$pitch_offset_r2),
    roll_offset      = num(pr$roll_offset_deg),
    coreg_corr       = num(meta$axis_mapping$coreg_corr),        # accel<->gyro co-registration (Phase 2)
    hard_iron_uT     = num(pr$hard_iron_offset_uT),
    # magnetometer heading QC: the APPLIED fit's QC, falling back to the PROPOSED estimate's (a well-covered
    # deployment that was not yet run through processTagData still reports its proposed confidence)
    heading_conf     = chr(mqc(meta$mag_calibration, "confidence")),
    mag_radcv        = num(mqc(meta$mag_calibration, "radcv")),
    mag_dip_resid    = num(mqc(meta$mag_calibration, "igrf_residual")),
    declination      = num(pr$magnetic_declination),
    paddle_acceptance = num(pr$paddle_acceptance_pct),
    paddle_failure    = chr(pr$paddle_dominant_failure),
    drift_status     = chr(dd$status %||% "none"),
    drift_offset_m   = if (!is.null(off) && length(off) == 2L) max(abs(off)) else NA_real_,
    drift_residual_m = num(if (!is.null(dd)) dd$outcome$residual_m else NULL),
    drift_anchors    = intg(if (!is.null(dd)) dd$n_anchors else NULL),
    hz_in            = num(meta$sensors$sampling_hz_original),
    hz_out           = num(meta$sensors$sampling_hz_processed),
    n_in             = intg(pr$n_input),
    n_out            = intg(pr$n_output),
    flag             = if (length(flags)) paste(flags, collapse = ",") else "",
    stringsAsFactors = FALSE)
}


#' The last audit-trail record for a given step (or NULL). Last wins if a step ran more than once.
#' @keywords internal
#' @noRd
.lastProcessingRecord <- function(meta, step) {
  recs <- meta$processing
  if (is.null(recs) || !length(recs)) return(NULL)
  hit <- NULL
  for (rec in recs) if (identical(rec$step, step)) hit <- rec
  hit
}


#' Print a processing summary
#'
#' Renders the cohort processing sheet as an aligned table, one row per deployment, with a short
#' banner giving the number of deployments covered.
#'
#' @param x A `nautilus_processing_summary` object from [processingSummary()].
#' @param ... Unused.
#' @return `x`, invisibly. Called for the printed output.
#' @seealso [processingSummary()]
#' @exportS3Method print nautilus_processing_summary
print.nautilus_processing_summary <- function(x, ...) {
  df <- as.data.frame(x)
  if (!nrow(df)) { cat("# processing summary: 0 deployments\n"); return(invisible(x)) }
  disp <- df
  for (nm in names(disp)) if (is.numeric(disp[[nm]])) disp[[nm]] <- round(disp[[nm]], 2)
  cat(sprintf("# processing summary: %d deployment%s\n", nrow(df), if (nrow(df) != 1L) "s" else ""))
  print(disp, row.names = FALSE, ...)
  invisible(x)
}
