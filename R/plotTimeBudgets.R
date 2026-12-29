#' Plot time budgets by deployment and population
#'
#' @description
#' Show the percentage of observed time spent in each depth, temperature,
#' oxygen or other numeric range. Horizontal bars show a deployment's time
#' budget or the mean across deployments with standard error (SE) whiskers.
#' Request several variables to compare their separate time budgets side by side.
#'
#' @details
#' Each variable uses its own finite observations. Within a deployment and phase,
#' a sample receives the time to the next observation. Repeated timestamps add
#' no interval. The last observation and gaps longer than `gap.factor`
#' times the median positive interval receive one median interval. Each observed
#' deployment, variable and phase therefore has its own denominator and sums to
#' 100 percent, even when oxygen readings are sparse or nights are short.
#'
#' Each contributing deployment carries equal weight in the population mean.
#' Multiple deployments on the same animal count separately. The displayed
#' sample size counts contributors for that variable and phase. A missing
#' measurement or phase is shown as missing and contributes no zeroes.
#' Deployments with no usable time series are skipped. A variable absent
#' everywhere is dropped with a warning. If nothing can be binned, the call stops.
#'
#' All panels for a variable share bin edges. Each band has the same height
#' regardless of bin width. Depth increases downwards and other variables
#' increase upwards. Bins include their lower edge. Values outside the bin
#' range are counted in the nearest end bin with a warning. This includes
#' negative readings when the default depth bins start at zero.
#'
#' @param data Processed data as a table split by `id.col`, a list of deployment
#'   tables or `nautilus_tag` objects, or paths to deployment `.rds` files.
#' @param variable Character vector of numeric column names in display order.
#'   Built-in labels cover `"depth"` (default), `"temp"`, `"oxygen"` and `"oxygen_sat"`.
#' @param view `"population"` (default) shows the mean and SE by group.
#'   `"deployments"` shows each deployment with its observed duration.
#'   `"stacked"` repeats the full group mean above its deployments on every page.
#' @param group.by A data or tag metadata column (see [metadataColumns()]),
#'   a named vector mapping deployment IDs to groups, or a two-column table
#'   of IDs and groups. `NULL` uses one population. Groups organise deployment
#'   pages in both views that show deployments. Missing labels are flagged and
#'   excluded from grouped panels and means but retained in `deployments`.
#'   If no labels resolve, the function warns and uses a single population.
#' @param diel Logical. Mirror night on the left and day on the right, each
#'   normalised separately. Deployments without a position cannot contribute to
#'   a split. If no positions resolve, a warning precedes an all-hours analysis.
#' @param bin.width Positive uniform bin width, or a named numeric vector of
#'   widths by variable, e.g. `c(depth = 10, temp = 0.5)`.
#' @param breaks Numeric bin edges, or a named list of edge vectors by variable.
#'   Each needs at least two distinct finite values.
#' @param n.bins Approximate bin count (integer at least two), or a named
#'   numeric vector of counts. For each variable, `breaks` takes precedence
#'   over `bin.width`, then `n.bins`. Unnamed specifications apply to every
#'   variable. Unspecified variables use finer bins near the surface for depth
#'   and uniform bins otherwise.
#' @param gap.factor Gap threshold as a multiple of the median positive
#'   sampling interval (at least one, default three).
#' @param order.by Order groups and deployments within groups by `"id"`
#'   (alphabetical), `"input"` (first appearance) or `"median"` (ascending
#'   median of finite measurements, missing values last). Group ordering
#'   uses all finite measurements in each group.
#' @param order.metric Requested variable for median ordering. Defaults to
#'   the first available variable. The same order applies to every column.
#' @param same.scale Logical. Share the percentage scale across panels and
#'   pages for each variable (default). `FALSE` scales each panel independently.
#' @param max.per.page Positive integer limiting deployments per page, or
#'   groups in the population view. The default `NULL` chooses a layout
#'   automatically. A repeated population row does not count towards this limit.
#' @param coords Position fallback for `diel`. Supply `c(lon, lat)`, a list of
#'   such pairs named by deployment ID, or a table with ID, longitude and
#'   latitude in that order. Data coordinates take precedence, followed by
#'   `coords` and then tag metadata.
#' @param theme A [plotTheme()] object or list of overrides.
#' @param plot Draw on the active device. Use `FALSE` without `plot.file` to
#'   compute both tables without opening a device.
#' @param plot.file Optional path to a multi-page PDF, independent of `plot`.
#' @param id.col,datetime.col Column names for the deployment ID and timestamp.
#' @param verbose Use `FALSE`, `0` or `"quiet"` for silence, `TRUE`, `1` or
#'   `"normal"` for a summary, or `2` or `"detailed"` (default) for progress,
#'   modal bins and skipped deployments.
#'
#' @return Invisibly, a list of two data frames independent of `view`.
#'   Both contain `group` (`NA` for one ungrouped population), `variable`,
#'   `phase` (`"all"` or `"night"` and `"day"`), `bin_min`, `bin_max` and `bin_mid`.
#'   - `deployments` adds `id`, `hours` and `pct` per observed deployment,
#'     variable, phase and bin.
#'   - `population` adds `n_deployments`, `mean_pct`, `sd_pct` (sample standard
#'     deviation) and `se_pct` (SD divided by the square root of the count).
#'     SD and SE are `NA` with fewer than two contributors. The mean is `NA`
#'     with no contributors.
#'
#' @seealso [plotDepthProfiles()], [plotDistributions()], [plotDives()],
#'   [summarizeTagData()], [plotTheme()]
#' @examples
#' tags <- data.frame(ID = rep(c("A", "B"), each = 4),
#'                    datetime = as.POSIXct("2024-06-01", tz = "UTC") + 60 * 1:8,
#'                    depth = c(2, 4, 6, 9, 3, 10, 12, 14),
#'                    temp = c(21, 21, 20, 19, 20, 19, 18, 18))
#' plotTimeBudgets(tags)
#' budgets <- plotTimeBudgets(tags, c("depth", "temp"), view = "stacked",
#'                            bin.width = c(depth = 5, temp = 1), plot = FALSE)
#' budgets$population
#' @export
plotTimeBudgets <- function(data,
                            variable     = "depth",
                            view         = c("population", "deployments", "stacked"),
                            group.by     = NULL,
                            diel         = FALSE,
                            bin.width    = NULL,
                            breaks       = NULL,
                            n.bins       = NULL,
                            gap.factor   = 3,
                            order.by     = c("id", "input", "median"),
                            order.metric = NULL,
                            same.scale   = TRUE,
                            max.per.page = NULL,
                            coords       = NULL,
                            theme        = plotTheme(),
                            plot         = TRUE,
                            plot.file    = NULL,
                            id.col       = "ID",
                            datetime.col = "datetime",
                            verbose      = "detailed") {
  start.time <- Sys.time()
  lvl <- .verbosity(verbose)
  view <- match.arg(view)
  order.by <- match.arg(order.by)
  .assert_flag(plot, "plot")
  .assert_flag(same.scale, "same.scale")
  .assert_count(max.per.page, "max.per.page", null_ok = TRUE)
  .assert_writable_file(plot.file, "plot.file", ext = "pdf")
  theme <- .as_control(theme, plotTheme, "nautilus_theme", "theme")

  budget <- .tadCollect(data, variable, group.by, diel, bin.width, breaks, n.bins,
                        gap.factor, order.by, order.metric, coords, id.col, datetime.col, lvl)
  pop <- .tadPopulation(budget)
  if (plot || !is.null(plot.file)) {
    .tadDraw(budget, pop$profiles, view, max.per.page, same.scale, theme, plot, plot.file)
  }

  if (lvl >= 1L) {
    .log_summary(lvl)
    for (v in names(budget$breaks)) {
      for (ph in budget$phases) {
        for (g in names(budget$groups)) {
          a <- pop$profiles[[v]][[ph]][[g]]
          if (!a$n) next
          label <- paste(c(if (budget$grouped) g, if (ph != "all") ph, .tadVarName(v)), collapse = " / ")
          i <- which.max(a$mean)
          .log_detail(lvl, sprintf("%s: modal bin %s (%.0f%% of time), n = %d",
                                   label, .tadBinRange(budget$breaks[[v]], i, v), a$mean[i], a$n))
        }
      }
    }
    n <- length(budget$ids)
    .log_done(lvl, n, " deployment", if (n != 1L) "s", " summarised")
    if (!is.null(plot.file)) .log_arrow(lvl, "plots: ", plot.file)
    .log_runtime(lvl, start.time)
  }
  invisible(list(deployments = budget$deployments, population = pop$table))
}

# The legacy heatmap shares the same duration calculation. Keep only the small
# per-bin summaries and ordered IDs after resolving the common bin edges.
.tadCollect <- function(data, variable, group.by, diel, bin.width, breaks, n.bins,
                        gap.factor, order.by, order.metric, coords, id.col, datetime.col,
                        lvl, label = "plotTimeBudgets") {
  if (!is.character(variable) || !length(variable) || anyNA(variable) || any(!nzchar(trimws(variable))))
    .abort("{.arg variable} must contain one or more non-empty column names.")
  variable <- unique(unname(variable))
  .assert_string(order.metric, "order.metric", null_ok = TRUE)
  if (!is.null(order.metric) && !order.metric %in% variable)
    .abort("{.arg order.metric} must be one of {.arg variable}: {.val {variable}}.")
  .assert_flag(diel, "diel")
  .assert_string(id.col, "id.col")
  .assert_string(datetime.col, "datetime.col")
  .assert_number(gap.factor, "gap.factor", min = 1)
  widths <- .tadBinSpec(bin.width, "bin.width", variable)
  edges <- .tadBinSpec(breaks, "breaks", variable)
  counts <- .tadBinSpec(n.bins, "n.bins", variable)
  if (!is.null(coords)) .tadCheckCoordinates(coords)

  src <- .resolveInput(data, id.col)

  # Group levels are not known until all deployment metadata has been read.
  grp_desc <- if (is.null(group.by)) "one population"
              else if (is.character(group.by) && length(group.by) == 1L) sprintf("grouped by %s", group.by)
              else "grouped"
  .log_header(lvl, label,
              sprintf("Time budgets for %s", paste(vapply(variable, .tadVarName, ""), collapse = ", ")),
              bullets = sprintf("Input: %d deployment%s \u00b7 %s%s", src$n, if (src$n != 1) "s" else "",
                                grp_desc, if (diel) " \u00b7 diel split" else ""))

  ## ---- load each deployment: per-variable series, time, group, diel phase ----
  loaded <- list(); n_missing <- 0L; dup_ids <- character(0)
  pb <- .log_progress_start(lvl, src$n, "Loading")                  # live bar at detailed verbosity (lvl >= 2)
  input <- seq_len(src$n)
  if (is.data.frame(data)) input <- order(match(src$ids, as.character(data[[id.col]])))
  for (i in input) {
    .log_progress_step(pb)
    x <- src$get(i)
    id <- if (is.data.frame(data)) src$ids[i] else as.character(.getMeta(x)$id)
    if (length(id) != 1L || is.na(id) || !nzchar(id)) id <- src$ids[i]
    if (is.na(id) || !nzchar(id)) id <- as.character(i)
    if (!(datetime.col %in% names(x))) { n_missing <- n_missing + 1L; next }
    tnum <- .tadTimeSeconds(x[[datetime.col]], datetime.col, id)
    series <- lapply(variable, function(v) {
      if (!v %in% names(x)) return(NULL)
      z <- .asNumericSafe(x[[v]])
      if (any(is.finite(z))) z else NULL
    })
    names(series) <- variable
    if (all(vapply(series, is.null, logical(1)))) { n_missing <- n_missing + 1L; next }
    phase <- if (diel) .tadDielPhase(x, coords, id, datetime.col, lvl) else NULL
    # `loaded` is keyed by id, so a repeated id would overwrite an earlier record and drop it from the
    # figure without a word. Ids are made unique instead, and the collision is reported.
    if (!is.null(loaded[[id]])) { dup_ids <- c(dup_ids, id); id <- .tadUniqueId(id, names(loaded)) }
    group <- .deploymentGroup(x, id, group.by)
    if (!is.na(group) && !nzchar(trimws(group))) group <- NA_character_
    loaded[[id]] <- list(group = group, t = tnum, series = series, phase = phase)
  }
  .log_progress_done(pb)
  if (!length(loaded)) .abort(c("No deployment has usable {.field {variable}} + {.field {datetime.col}} data.",
                                "i" = "Check the {.arg variable} / {.arg datetime.col} column names."))
  if (length(dup_ids)) {
    dups <- unique(dup_ids)
    n_dup <- length(dups); suffixed <- paste0(dups[1], "_2")
    cli::cli_warn(c("{n_dup} deployment id{?s} appeared more than once.",
                    "i" = "Repeated: {.val {dups}}. Each extra record was kept under a suffixed id ({.val {suffixed}}), so none is lost."))
  }

  if (diel && !any(vapply(loaded, function(d) !is.null(d$phase) && any(!is.na(d$phase)), logical(1)))) {
    cli::cli_warn(c("{.arg diel = TRUE} needs coordinates, and none could be resolved for any deployment.",
                    "i" = "Using all hours instead. Supply {.arg coords}, or lon/lat columns/metadata."))
    diel <- FALSE
  }

  has_data <- vapply(variable, function(v) any(vapply(loaded, function(d) !is.null(d$series[[v]]), logical(1))), logical(1))
  if (!all(has_data)) {
    absent <- variable[!has_data]; kept <- variable[has_data]
    cli::cli_warn(c("Absent from every deployment: {.val {absent}}.",
                    "i" = "Using {.val {kept}} only."))
    variable <- kept
  }

  phases <- if (diel) c("night", "day") else "all"
  breaks_by_var <- binned <- rows <- list()
  thin <- character()
  for (v in variable) {
    # Collect ranges per deployment to avoid concatenating entire high-rate records.
    vals <- lapply(loaded, function(d) d$series[[v]])
    vals <- Filter(Negate(is.null), vals)
    rng <- range(vapply(vals, range, numeric(2), finite = TRUE))
    br <- .tadResolveBreaks(v, rng, widths[[v]], edges[[v]], counts[[v]])
    breaks_by_var[[v]] <- br
    nb <- length(br) - 1L
    if (rng[1] < br[1] || rng[2] > br[nb + 1L]) {
      n_out <- sum(vapply(vals, function(z) sum(is.finite(z) & (z < br[1] | z > br[nb + 1L])), numeric(1)))
      total <- sum(vapply(vals, function(z) sum(is.finite(z)), numeric(1)))
      cli::cli_warn(c(
        "{.val {v}}: {n_out} sample{?s} ({round(100 * n_out / total, 2)}%) fall outside the bin range and were counted in the edge bins.",
        "i" = "Observed range {signif(rng[1], 5)} to {signif(rng[2], 5)}. Bin edges span {br[1]} to {br[nb + 1L]}."))
    }
    for (id in names(vals)) {
      d <- loaded[[id]]
      sv <- vals[[id]]
      for (ph in phases) {
        if (ph == "all") {
          tb <- .timeAtDepthBins(sv, d$t, br, gap.factor)
        } else {
          keep <- which(d$phase == ph)
          if (length(keep) < 2L) next
          tb <- .timeAtDepthBins(sv[keep], d$t[keep], br, gap.factor)
        }
        if (sum(tb$time) <= 0) {
          thin <- c(thin, id)
          next
        }
        binned[[v]][[ph]][[id]] <- list(mean = tb$pct, se = 0, hours = sum(tb$time) / 3600)
        rows[[length(rows) + 1L]] <- data.frame(
          id = id, group = d$group, variable = v, phase = ph,
          bin_min = br[-(nb + 1L)], bin_max = br[-1L],
          bin_mid = (br[-1L] + br[-(nb + 1L)]) / 2, hours = tb$time / 3600, pct = tb$pct)
      }
    }
  }
  if (!length(rows)) .abort("No deployment has enough usable observations to compute time budgets.")
  if (length(thin)) {
    thin <- unique(thin)
    cli::cli_warn("Some time budgets had too few usable samples and were excluded for {.val {thin}}.")
  }
  if (n_missing > 0) .log_detail(lvl, sprintf("skipped (no data): %d deployment%s", n_missing, if (n_missing != 1) "s" else ""))
  deployments <- do.call(rbind, rows)
  rownames(deployments) <- NULL
  loaded <- loaded[names(loaded) %in% deployments$id]
  variable <- names(binned)
  metric <- if (is.null(order.metric) || !order.metric %in% variable) variable[1L] else order.metric
  ids <- names(loaded)
  if (order.by == "id") ids <- sort(ids)
  if (order.by == "median") {
    med <- vapply(loaded, function(d) {
      z <- d$series[[metric]]
      if (is.null(z)) NA_real_ else stats::median(z[is.finite(z)])
    }, numeric(1))
    ids <- ids[order(med, na.last = TRUE)]
  }

  grp <- vapply(loaded, function(d) d$group, character(1))
  grouped <- !is.null(group.by) && any(!is.na(grp))
  if (grouped) {
    group_levels <- .tadGroupLevels(loaded, grp, order.by, metric)
    groups <- split(ids, factor(grp[ids], levels = group_levels))
    if (anyNA(grp)) {
      missing <- names(grp)[is.na(grp)]
      cli::cli_warn("Deployments with no {.arg group.by} value are excluded from grouped panels and means: {.val {missing}}.")
    }
  } else {
    if (!is.null(group.by))
      cli::cli_warn("No deployment has a usable {.arg group.by} value. Using a single population.")
    groups <- list(All = ids)
  }
  list(deployments = deployments, binned = binned, breaks = breaks_by_var[variable],
       phases = phases, groups = groups, grouped = grouped, ids = ids)
}

# Aggregate once per group, variable and phase. A whole missing phase still
# has a sample size of zero. It has no estimated percentage in any bin.
.tadPopulation <- function(budget) {
  profiles <- rows <- list()
  for (v in names(budget$breaks)) {
    br <- budget$breaks[[v]]
    nb <- length(br) - 1L
    for (g in names(budget$groups)) {
      for (ph in budget$phases) {
        cells <- budget$binned[[v]][[ph]]
        ids <- intersect(budget$groups[[g]], names(cells))
        n <- length(ids)
        m <- do.call(cbind, lapply(cells[ids], function(x) x$mean))
        avg <- if (n) rowMeans(m) else rep(NA_real_, nb)
        sd <- if (n > 1L) apply(m, 1L, stats::sd) else rep(NA_real_, nb)
        se <- sd / sqrt(n)
        profiles[[v]][[ph]][[g]] <- list(mean = avg, se = se, n = n)
        rows[[length(rows) + 1L]] <- data.frame(
          group = if (budget$grouped) g else NA_character_, variable = v, phase = ph,
          bin_min = br[-(nb + 1L)], bin_max = br[-1L], bin_mid = (br[-1L] + br[-(nb + 1L)]) / 2,
          n_deployments = n, mean_pct = avg, sd_pct = sd, se_pct = se)
      }
    }
  }
  table <- do.call(rbind, rows)
  rownames(table) <- NULL
  list(table = table, profiles = profiles)
}
