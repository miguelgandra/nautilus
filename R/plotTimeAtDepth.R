#' Legacy time-at-depth profiles and heatmaps
#'
#' @description
#' Deprecated in favour of [plotTimeBudgets()]. For a profile, remove `style`
#' and use `plotTimeBudgets(..., view = "population")$deployments` to retrieve
#' the original table. The legacy entry point retains its positional argument
#' order and heatmap for one transition release.
#'
#' @inheritParams plotTimeBudgets
#' @param variable One or two numeric column names. Defaults to `"depth"`.
#' @param style `"profile"` for population profiles or `"heatmap"` for the
#'   legacy deployment-by-bin heatmap. The heatmap ignores `diel` and group
#'   faceting. Use `plotTimeBudgets(..., view = "deployments")` for profiles
#'   split by deployment.
#' @param plot Draw on the active device. When `FALSE`, supply `plot.file`.
#' @return Invisibly, the `deployments` data frame described in [plotTimeBudgets()].
#' @seealso [plotTimeBudgets()]
#' @export
plotTimeAtDepth <- function(data,
                            variable     = "depth",
                            group.by     = NULL,
                            diel         = FALSE,
                            style        = c("profile", "heatmap"),
                            bin.width    = NULL,
                            breaks       = NULL,
                            n.bins       = NULL,
                            gap.factor   = 3,
                            order.by     = c("id", "input", "median"),
                            same.scale   = TRUE,
                            coords       = NULL,
                            theme        = plotTheme(),
                            plot         = TRUE,
                            plot.file    = NULL,
                            id.col       = "ID",
                            datetime.col = "datetime",
                            verbose      = "detailed") {

  .Deprecated("plotTimeBudgets", msg = paste(
    "plotTimeAtDepth() is deprecated. Use plotTimeBudgets() without style",
    "and select $deployments for the original table. Legacy heatmaps are available for this release only."))
  style <- match.arg(style)
  order.by <- match.arg(order.by)
  variable <- unique(as.character(variable))
  if (!length(variable) || length(variable) > 2L) .abort("{.arg variable} must be one or two column names.")
  .assert_flag(plot, "plot")
  if (!plot && is.null(plot.file))
    .abort(c("Nothing to plot.", "i" = "Set {.arg plot = TRUE} or provide a {.arg plot.file}."))
  if (style == "profile") {
    result <- plotTimeBudgets(data, variable, group.by = group.by, diel = diel,
                              bin.width = bin.width, breaks = breaks, n.bins = n.bins,
                              gap.factor = gap.factor, order.by = order.by, same.scale = same.scale,
                              coords = coords, theme = theme, plot = plot, plot.file = plot.file,
                              id.col = id.col, datetime.col = datetime.col, verbose = verbose)
    return(invisible(result$deployments))
  }

  lvl <- .verbosity(verbose)
  .assert_flag(diel, "diel")
  .assert_flag(same.scale, "same.scale")
  .assert_writable_file(plot.file, "plot.file", ext = "pdf")
  theme <- .as_control(theme, plotTheme, "nautilus_theme", "theme")
  if (diel && lvl >= 1L) cli::cli_alert_info("The diel split is ignored for heatmaps.")
  if (!is.null(group.by) && lvl >= 1L) cli::cli_alert_info("Group faceting is ignored for heatmaps.")
  budget <- .tadCollect(data, variable, group.by, FALSE, bin.width, breaks, n.bins,
                        gap.factor, order.by, NULL, coords, id.col, datetime.col, lvl, "plotTimeAtDepth")
  draw <- function(to.file, unicode) {
    graphics::par(family = theme$font.family)
    .tadRenderHeatmaps(budget$binned, budget$breaks, names(budget$breaks), budget$ids, theme)
  }
  s <- max(1, theme$cex * 0.92)
  width <- (1.5 + max(3.6 * length(budget$breaks), 0.30 * length(budget$ids))) * s
  height <- max(5.4, 1.5 + 0.20 * (max(lengths(budget$breaks)) - 1L)) * s
  .renderToDevices(draw, plot = plot, plot.file = plot.file, width = width, height = height)
  .log_done(lvl, length(budget$ids), " deployments plotted (heatmap)")
  if (!is.null(plot.file)) .log_arrow(lvl, "plots: ", plot.file)
  invisible(budget$deployments)
}
