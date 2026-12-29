# Tests for plotTimeBudgets() (profile-grid model): the tidy return table (data product), the
# duration-weighting, binning (incl. surface-fine defaults), grouping, diel split, and rendering.

.mk_tad <- function(id, depth_fun, n = 300, species = "A", lon = -8, lat = 37) {
  t0 <- as.POSIXct("2021-06-01 00:00", tz = "UTC")
  d <- pmax(0, depth_fun(n))
  data.table::data.table(ID = id, datetime = t0 + seq_len(n) * 120, depth = d,
                         temp = pmax(11, 25 - 0.03 * d), lon = lon, lat = lat, species = species)
}
.tad_cohort <- function() list(
  A01 = .mk_tad("A01", function(n) abs(rnorm(n, 8, 5)),  species = "shallow"),
  A02 = .mk_tad("A02", function(n) abs(rnorm(n, 60, 15)), species = "deep"),
  A03 = .mk_tad("A03", function(n) abs(rnorm(n, 30, 20)), species = "deep"))
.to_pdf <- function(...) {
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  res <- suppressMessages(plotTimeBudgets(..., plot = FALSE, plot.file = pf, verbose = FALSE))
  list(res = res$deployments, size = file.size(pf))
}

test_that("returns a tidy id x variable x phase x bin table; pct sums to 100 per id/variable/phase", {
  out <- .to_pdf(.tad_cohort())
  s <- out$res
  expect_named(s, c("id", "group", "variable", "phase", "bin_min", "bin_max", "bin_mid", "hours", "pct"))
  expect_setequal(unique(s$id), c("A01", "A02", "A03"))
  expect_equal(unique(s$variable), "depth"); expect_equal(unique(s$phase), "all")
  sums <- tapply(s$pct, s$id, sum)
  expect_true(all(abs(sums - 100) < 1e-6))
  expect_true(out$size > 0)
})

test_that("time is DURATION-weighted, not row-counted, and gaps are capped", {
  t <- as.POSIXct("2021-01-01", tz = "UTC") + c(seq_len(100), 1e6 + seq_len(100))
  g <- data.table::data.table(ID = "G", datetime = t, depth = c(rep(5, 100), rep(80, 100)))
  s <- .to_pdf(list(G = g), bin.width = 20)$res
  shallow <- sum(s$hours[s$bin_mid < 40]); deep <- sum(s$hours[s$bin_mid >= 40])
  expect_equal(shallow, deep, tolerance = 0.02)                # gap NOT credited to the shallow bin
  expect_lt(shallow + deep, 0.2)                               # ~200 s total, not ~1e6 s
})

test_that(".timeAtDepthBins weights a variable-rate record by true durations", {
  tb <- nautilus:::.timeAtDepthBins(v = c(5, 15, 15), tnum = c(0, 10, 11), breaks = c(0, 10, 20), gap.factor = 3)
  expect_gt(tb$time[1], tb$time[2])
  expect_equal(tb$pct[1] + tb$pct[2], 100, tolerance = 1e-6)
})

test_that("two variables produce a depth AND temperature table", {
  s <- .to_pdf(.tad_cohort(), variable = c("depth", "temp"))$res
  expect_setequal(unique(s$variable), c("depth", "temp"))
  # each variable's pct still sums to 100 per deployment
  chk <- tapply(s$pct, paste(s$id, s$variable), sum)
  expect_true(all(abs(chk - 100) < 1e-6))
})

test_that("grouping by a column facets and tags rows with the group", {
  s <- .to_pdf(.tad_cohort(), group.by = "species")$res
  expect_setequal(unique(s$group), c("shallow", "deep"))
  expect_equal(s$group[s$id == "A02"][1], "deep")
})

test_that("grouping accepts a named id -> group vector", {
  s <- .to_pdf(.tad_cohort(), group.by = c(A01 = "g1", A02 = "g2", A03 = "g2"))$res
  expect_setequal(unique(s$group), c("g1", "g2"))
})

test_that("diel = TRUE splits into night/day, each summing to 100 per deployment/phase", {
  s <- .to_pdf(.tad_cohort(), diel = TRUE)$res
  expect_setequal(unique(s$phase), c("night", "day"))
  sums <- tapply(s$pct, paste(s$id, s$phase), sum)
  expect_true(all(abs(sums - 100) < 1e-6))
})

test_that("bin.width and explicit breaks are honoured", {
  co <- .tad_cohort()
  s1 <- .to_pdf(co, bin.width = 20)$res
  expect_equal(unique(round(s1$bin_max - s1$bin_min, 6)), 20)
  s2 <- .to_pdf(co, breaks = c(0, 10, 25, 50, 200))$res
  expect_equal(sort(unique(s2$bin_min)), c(0, 10, 25, 50))
})

test_that("a theme object (or a list of overrides) is accepted", {
  expect_no_error(.to_pdf(.tad_cohort(), theme = plotTheme("minimal", day = "#EAF3FB")))
  expect_no_error(.to_pdf(.tad_cohort(), theme = list(preset = "classic")))   # coerced via .as_control
})

test_that("plot = TRUE restores the caller's device and par (no leak)", {
  caller <- tempfile(fileext = ".pdf"); grDevices::pdf(caller)
  on.exit({ grDevices::dev.off(); unlink(caller) }, add = TRUE)
  cur <- grDevices::dev.cur(); before <- graphics::par(no.readonly = TRUE)
  suppressMessages(plotTimeBudgets(.tad_cohort(), plot = TRUE, verbose = FALSE))
  expect_identical(grDevices::dev.cur(), cur)
  expect_identical(graphics::par(no.readonly = TRUE), before)
})

test_that("argument validation aborts clearly", {
  co <- .tad_cohort()
  expect_error(plotTimeBudgets(co, style = "profile"), "unused argument")
  expect_error(plotTimeBudgets(co, variable = "nope", plot = FALSE, plot.file = tempfile(fileext = ".pdf"),
                               verbose = FALSE), "no deployment has usable", ignore.case = TRUE)
  expect_error(plotTimeBudgets(co, gap.factor = 0.5, plot = FALSE, plot.file = tempfile(fileext = ".pdf"),
                               verbose = FALSE), "gap.factor", ignore.case = TRUE)
  expect_error(plotTimeBudgets(co, variable = c("depth", ""), plot = FALSE, plot.file = tempfile(fileext = ".pdf"),
                               verbose = FALSE), "variable", ignore.case = TRUE)
})

test_that("depth defaults to surface-fine non-uniform bins; temperature to uniform", {
  d <- nautilus:::.tadDefaultBreaks("depth", c(0, 500))
  expect_true(all(diff(d) > 0))
  expect_lt(d[2] - d[1], utils::tail(diff(d), 1))              # shallow bins narrower than deep bins
  tt <- nautilus:::.tadDefaultBreaks("temp", c(12, 27))
  expect_length(unique(diff(tt)), 1L)                          # uniform
})

test_that(".binLabels ranges and an open-ended top bin", {
  expect_equal(nautilus:::.binLabels(c(0, 10, 25, 50)), c("0-10", "10-25", ">25"))
})

test_that("the verbose header precedes the loading bar, and the summary names the modal BIN", {
  # The header used to be printed after the load loop, so the progress bar appeared with no context and
  # the title arrived once the work was already done. It can only move if the bullet stops depending on
  # post-load state (it used to interpolate length(loaded)/glevels/grouped).
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  txt <- paste(cli::cli_fmt(suppressWarnings(
    plotTimeBudgets(.tad_cohort(), variable = c("depth", "temp"),
                    plot = FALSE, plot.file = pf, verbose = 2))), collapse = "\n")
  expect_match(txt, "plotTimeBudgets")
  expect_lt(regexpr("plotTimeBudgets", txt, fixed = TRUE)[1],
            regexpr("SUMMARY", txt, fixed = TRUE)[1])          # header before summary
  expect_match(txt, "Input: 3 deployments")                    # counted pre-load, from src$n

  # the modal bin is reported as a RANGE with units, and as a share of TIME (bins are duration-weighted,
  # so "of observations" would misdescribe it)
  expect_match(txt, "depth: modal bin [-0-9.]+\u2013[-0-9.]+ m \\([0-9]+% of time\\)")
  expect_match(txt, "temperature: modal bin")                  # spelled out, not the "temp" column name
})

test_that("group facets of a variable share one x scale unless same.scale = FALSE", {
  # Faceting exists to compare groups; per-panel autoscaling drew a 23% bar and a 41% bar at the same
  # length, ranking the groups backwards. Depth and temperature still scale independently of each other.
  skip_if_not_installed("data.table")
  set.seed(4)
  flat  <- .mk_tad("F1", function(n) runif(n, 0, 120), species = "flat")   # time spread thinly over bins
  peaky <- .mk_tad("P1", function(n) rep(3, n), species = "peaky")         # ~all time in one bin
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  s <- suppressMessages(plotTimeBudgets(list(F1 = flat, P1 = peaky), group.by = "species",
                                        plot = FALSE, plot.file = pf, verbose = FALSE))
  peak_by_group <- tapply(s$deployments$pct, s$deployments$group, max)
  expect_gt(max(peak_by_group) / min(peak_by_group), 2)        # the groups genuinely differ in scale
  expect_true(file.size(pf) > 0)
  # both settings must render; same.scale is validated as a flag
  expect_silent(suppressMessages(plotTimeBudgets(list(F1 = flat, P1 = peaky), group.by = "species",
                                                 same.scale = FALSE, plot = FALSE, plot.file = pf, verbose = FALSE)))
  expect_error(suppressMessages(plotTimeBudgets(list(F1 = flat), same.scale = "yes",
                                                plot = FALSE, plot.file = pf, verbose = FALSE)))
})

test_that("axis labelling: every bin keeps its label, and the x label names the aggregation unit", {
  # .binLabels used to be thinned to every other entry above 16 bins, which also deleted the open-top
  # ">X" label whenever nb was even, leaving the deepest stratum anonymous.
  br <- c(0, 2, 4, 6, 8, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 400, 600, 800, 1000)
  lab <- nautilus:::.binLabels(br)
  expect_length(lab, length(br) - 1L)
  expect_match(lab[length(lab)], "^>")                          # the top bin is the open-ended one

  # species-agnostic and unconditional: the percentages are per-deployment in BOTH diel and pooled modes
  expect_equal(nautilus:::.tadXlab("depth"), "Time at depth (% per deployment)")
  expect_equal(nautilus:::.tadXlab("temp"), "Time at temperature (% per deployment)")
  expect_false(any(grepl("shark", c(nautilus:::.tadXlab("depth"), nautilus:::.tadXlab("temp")))))
})

test_that("input problems fail by name instead of surfacing as raw R errors", {
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  one <- function(id = "A", cols = "depth", n = 200) {
    d <- data.table::data.table(ID = id, datetime = as.POSIXct("2023-01-01", tz = "UTC") + seq_len(n) * 60)
    if ("depth" %in% cols) d$depth <- abs(stats::rnorm(n, 10, 4))
    if ("temp"  %in% cols) d$temp  <- 20 + stats::rnorm(n)
    d
  }

  # a requested variable that NO deployment carries used to reach the renderer and die on
  # "invalid 'times' argument" -- after the whole load loop had run
  expect_warning(
    s <- suppressMessages(plotTimeBudgets(list(A = one("A"), B = one("B")), variable = c("depth", "temp"),
                                          plot = FALSE, plot.file = pf, verbose = FALSE)),
    "Absent from every deployment")
  expect_equal(unique(s$deployments$variable), "depth")                    # the usable variable is still plotted
  # when NO variable is usable anywhere the pre-existing load guard fires first, naming the columns
  expect_error(suppressMessages(plotTimeBudgets(list(A = one("A")), variable = "temp",
                                                plot = FALSE, plot.file = pf, verbose = FALSE)),
               "No deployment has usable")

  # degenerate `breaks` used to surface as "arguments imply differing number of rows" from a data.frame
  for (b in list(c(10, 10), 10, c(1, NA), c(0, Inf))) {
    expect_error(suppressMessages(plotTimeBudgets(list(A = one("A")), breaks = b,
                                                  plot = FALSE, plot.file = pf, verbose = FALSE)),
                 "breaks")
  }
  expect_error(suppressMessages(plotTimeBudgets(list(A = one("A")), breaks = c("a", "b"),
                                                plot = FALSE, plot.file = pf, verbose = FALSE)),
               "must be numeric")

  # duplicate ids used to overwrite each other silently: 3 inputs returned 2 deployments
  d1 <- one("DUP"); d2 <- one("DUP"); d3 <- one("Z")
  expect_warning(
    s2 <- suppressMessages(plotTimeBudgets(list(d1, d2, d3), plot = FALSE, plot.file = pf, verbose = FALSE)),
    "appeared more than once")
  expect_setequal(unique(s2$deployments$id), c("DUP", "DUP_2", "Z"))       # none dropped

  # order.by = "median" used to abort with an opaque vapply length error when a deployment lacked the
  # ordering variable; such a deployment now simply sorts last
  co <- list(A = one("A", c("depth", "temp")), B = one("B", "temp"))
  expect_no_error(suppressWarnings(suppressMessages(
    plotTimeBudgets(co, variable = c("depth", "temp"), order.by = "median",
                    group.by = c(A = "g1", B = "g2"), plot = FALSE, plot.file = pf, verbose = FALSE))))
  expect_no_error(suppressWarnings(suppressMessages(
    plotTimeBudgets(co, variable = c("depth", "temp"), order.by = "median", view = "deployments",
                    plot = FALSE, plot.file = pf, verbose = FALSE))))
})

test_that("silently-wrong inputs are corrected or reported, never quietly plotted", {
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  mk <- function(id, dep) data.frame(ID = id,
                                     datetime = as.POSIXct("2023-01-01", tz = "UTC") + seq_len(length(dep)) * 60,
                                     depth = dep, stringsAsFactors = FALSE)
  quiet <- function(e) suppressWarnings(suppressMessages(e))
  # messages only: expect_warning() must still see the warning
  noisy <- function(e) suppressMessages(e)

  # a FACTOR column: as.numeric() on a factor gives level CODES, so 100/200/300 m used to be binned as
  # 1/2/3 - a completely wrong figure with no warning at all
  d <- mk("A", rep(c(100, 200, 300), each = 100)); d$depth <- factor(d$depth)
  s <- quiet(plotTimeBudgets(list(A = d), plot = FALSE, plot.file = pf, verbose = FALSE))
  expect_gt(max(s$deployments$bin_max), 250)                       # binned in metres, not in level codes

  # a datetime column that is not a date-time: the weights are elapsed SECONDS, so this used to give an
  # all-zero table that the console still reported as plotted
  d2 <- mk("A", abs(stats::rnorm(200, 50, 20))); d2$datetime <- as.character(d2$datetime)
  expect_error(quiet(plotTimeBudgets(list(A = d2), plot = FALSE, plot.file = pf, verbose = FALSE)),
               "must hold date-times")
  # Date is in DAYS, and used to come out 86400x too small
  d3 <- mk("A", abs(stats::rnorm(200, 50, 20))); d3$datetime <- as.Date("2023-01-01") + seq_len(200)
  s3 <- quiet(plotTimeBudgets(list(A = d3), plot = FALSE, plot.file = pf, verbose = FALSE))
  expect_equal(sum(s3$deployments$hours), 200 * 24, tolerance = 0.01)

  # findInterval(all.inside = TRUE) CLAMPS out-of-range samples into the edge bins, so breaks that miss
  # the data used to report "100% of time" in a bin holding nothing
  expect_warning(noisy(plotTimeBudgets(list(A = mk("A", abs(stats::rnorm(300, 50, 20)))),
                                       breaks = c(1000, 1500, 2000), plot = FALSE, plot.file = pf,
                                       verbose = FALSE)),
                 "fall outside the bin range")

  # a deployment with under two usable samples yielded an all-zero column that was averaged in like any
  # other, dragging the cohort mean down and breaking the per-id pct contract
  expect_warning(
    s4 <- noisy(plotTimeBudgets(list(A = mk("A", abs(stats::rnorm(300, 50, 20))), B = mk("B", 5)),
                                plot = FALSE, plot.file = pf, verbose = FALSE)),
    "too few usable samples")
  expect_false("B" %in% s4$deployments$id)
  expect_equal(sum(s4$deployments$pct[s4$deployments$id == "A"]), 100, tolerance = 1e-6)

  # a deployment with no group value is on no facet; it used to disappear while still counting as plotted
  g <- list(A = mk("A", abs(stats::rnorm(300, 50, 20))), B = mk("B", abs(stats::rnorm(300, 50, 20))),
            C = mk("C", abs(stats::rnorm(300, 50, 20))))
  expect_warning(noisy(plotTimeBudgets(g, group.by = c(A = "x", B = "x"), plot = FALSE, plot.file = pf,
                                       verbose = FALSE)),
                 "no .*group.* value")
})

test_that("the caller's own tables are not modified in place", {
  # .ensureMeta uses setDT()/setattr(), which act BY REFERENCE. Passing a list of data.frames used to
  # convert them to data.tables in the CALLER's environment, so a second call on the same objects could
  # behave differently for no visible reason.
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  tags <- list(T1 = data.frame(ID = "T1", datetime = as.POSIXct("2023-01-01", tz = "UTC") + seq_len(200) * 60,
                               depth = abs(stats::rnorm(200, 50, 20)), stringsAsFactors = FALSE))
  before_class <- class(tags$T1); before_attr <- names(attributes(tags$T1))
  invisible(suppressWarnings(suppressMessages(
    plotTimeBudgets(tags, plot = FALSE, plot.file = pf, verbose = FALSE))))
  expect_identical(class(tags$T1), before_class)
  expect_identical(names(attributes(tags$T1)), before_attr)

  # and the call is repeatable on the same objects
  expect_no_error(suppressWarnings(suppressMessages(
    plotTimeBudgets(tags, plot = FALSE, plot.file = pf, verbose = FALSE))))
})

test_that("malformed arguments abort by name rather than deep inside base graphics", {
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  one <- function(id = "A") data.frame(ID = id,
                                       datetime = as.POSIXct("2023-01-01", tz = "UTC") + seq_len(300) * 60,
                                       depth = abs(stats::rnorm(300, 50, 20)), stringsAsFactors = FALSE)
  quiet <- function(e) suppressWarnings(suppressMessages(e))
  co <- function(x) quiet(plotTimeBudgets(list(A = one()), diel = TRUE, coords = x,
                                          plot = FALSE, plot.file = pf, verbose = FALSE))

  # every malformed `coordinates` shape used to fall through .tadCoords() to NULL, silently skipping the
  # diel split for every deployment; a 2-column data.frame died on "undefined columns selected"
  expect_error(co(-25.5), "two finite numbers")
  expect_error(co(c(-25.5, 37.7, 1)), "two finite numbers")
  expect_error(co(c(NA, NA)), "two finite numbers")
  expect_error(co("abc"), "two finite numbers")
  expect_error(co(data.frame(id = "A", lon = 1)), "needs three columns")
  expect_error(co(c(400, 200)), "latitude out of range")          # lon/lat the wrong way round
  expect_silent(co(c(-25.5, 37.7)))                               # a valid pair still works

  # cex = 0 and bin.width = 0 both passed an inclusive `min = 0` and then failed opaquely (or silently
  # switched to a different bin scheme)
  expect_error(quiet(plotTimeBudgets(list(A = one()), theme = list(cex = 0),
                                     plot = FALSE, plot.file = pf, verbose = FALSE)), "greater than zero")
  expect_error(quiet(plotTimeBudgets(list(A = one()), bin.width = 0,
                                     plot = FALSE, plot.file = pf, verbose = FALSE)), "greater than zero")

  # a blank grouping cell is not a group level: gcols[[""]] was "subscript out of bounds"
  g <- list(A = one("A"), B = one("B"), C = one("C"))
  expect_no_error(quiet(plotTimeBudgets(g, group.by = c(A = "", B = "", C = "b"),
                                        plot = FALSE, plot.file = pf, verbose = FALSE)))
  # a grouping column nobody matches used to pool silently, after the header announced "grouped by ..."
  expect_warning(suppressMessages(plotTimeBudgets(g, group.by = "nosuchcol", plot = FALSE, plot.file = pf,
                                                  verbose = FALSE)),
                 "No deployment has a usable")
})

test_that("diel without resolvable coordinates falls back instead of returning NULL", {
  # every phase subset was empty, so `binned` stayed empty: the summary block died on
  # do.call(cbind, NULL) ("second argument must be a list"), or - when quiet - the function returned
  # NULL and wrote a blank page, against the documented data-frame return
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  nocoord <- lapply(c("A", "B"), function(id)
    data.frame(ID = id, datetime = as.POSIXct("2023-01-01", tz = "UTC") + seq_len(300) * 60,
               depth = abs(stats::rnorm(300, 50, 20)), stringsAsFactors = FALSE))
  names(nocoord) <- c("A", "B")
  expect_warning(s <- suppressMessages(plotTimeBudgets(nocoord, diel = TRUE, plot = FALSE,
                                                       plot.file = pf, verbose = FALSE)),
                 "needs coordinates")
  expect_s3_class(s$deployments, "data.frame")
  expect_gt(nrow(s$deployments), 0)
  expect_equal(unique(s$deployments$phase), "all")                            # fell back to the pooled profile
})

test_that("repeated timestamps are not each credited a full sampling interval", {
  # a 20 Hz record whose stamps were rounded to whole seconds reported 20 h for 1 h of data: every
  # zero-length gap was replaced by the modal interval, so time was counted 20 times over
  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  n <- 20 * 3600
  tt <- as.POSIXct("2023-01-01", tz = "UTC") + rep(seq_len(3600), each = 20)
  d <- data.frame(ID = "A", datetime = tt, depth = abs(stats::rnorm(n, 50, 20)), stringsAsFactors = FALSE)
  s <- suppressWarnings(suppressMessages(plotTimeBudgets(list(A = d), plot = FALSE, plot.file = pf,
                                                         verbose = FALSE)))
  expect_equal(sum(s$deployments$hours), 1, tolerance = 0.01)
  expect_equal(sum(s$deployments$pct), 100, tolerance = 1e-6)
})


# ---- axis orientation ------------------------------------------------------------------------------
# A depth axis reads down the page; every other variable keeps the conventional orientation. The two
# panels of a `variable = c("depth", "temp")` figure therefore run in OPPOSITE directions.

test_that(".tadFlipY inverts depth and nothing else", {
  expect_true(nautilus:::.tadFlipY("depth"))
  expect_false(nautilus:::.tadFlipY("temp"))
  expect_false(nautilus:::.tadFlipY("altitude"))     # an unrecognised variable reads conventionally
})


test_that("the profile panel honours flip.y in the direction of its y axis", {
  br  <- c(0, 10, 20, 30)
  agg <- list(all = data.frame(mean = c(10, 20, 30), se = c(1, 1, 1)))
  usr_for <- function(flip) {
    pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
    grDevices::pdf(pf); on.exit(grDevices::dev.off(), add = TRUE, after = FALSE)
    nautilus:::.tadProfilePanel(br, agg, diel = FALSE, theme = plotTheme(), fill = "grey50",
                                ylab = "y", xlab = "x", title = "t", title.col = "black",
                                subtitle = NULL, y.axis = TRUE, x.axis = TRUE, flip.y = flip)
    graphics::par("usr")[3:4]
  }
  down <- usr_for(TRUE); up <- usr_for(FALSE)
  expect_gt(down[1], down[2])          # flipped: bin 1 at the top
  expect_lt(up[1], up[2])              # conventional: bin 1 at the bottom
})


test_that("a depth-and-temperature figure draws its two panels in opposite directions", {
  # capture each panel's y range as it is drawn, in order
  seen <- list()
  tb <- nautilus:::.tadProfilePanel
  testthat::local_mocked_bindings(
    .tadProfilePanel = function(...) {
      out <- tb(...)
      seen[[length(seen) + 1L]] <<- graphics::par("usr")[3:4]
      out
    }, .package = "nautilus")

  pf <- tempfile(fileext = ".pdf"); on.exit(unlink(pf), add = TRUE)
  suppressMessages(plotTimeBudgets(.tad_cohort(), variable = c("depth", "temp"),
                                   plot = FALSE, plot.file = pf, verbose = FALSE))
  expect_length(seen, 2L)
  expect_gt(seen[[1]][1], seen[[1]][2])   # depth panel runs downwards
  expect_lt(seen[[2]][1], seen[[2]][2])   # temperature panel runs upwards
})

test_that("each y title sits just beyond its own bin labels in equal-width panels", {
  # Measure the rendered labels in margin lines, including a wide custom variable.
  axis <- graphics::axis
  mtext <- graphics::mtext
  edge <- gaps <- widths <- numeric()
  testthat::local_mocked_bindings(
    axis = function(side, ..., labels = TRUE, cex.axis = 1) {
      if (side == 2L) {
        inches <- max(graphics::strwidth(labels, "inches", cex = cex.axis))
        edge <<- graphics::par("mgp")[2] + inches / (graphics::par("mai")[2] / graphics::par("mar")[2])
      }
      axis(side, ..., labels = labels, cex.axis = cex.axis)
    },
    mtext = function(text, side = 3, line = 0, ...) {
      if (side == 2L) {
        gaps <<- c(gaps, line - edge)
        widths <<- c(widths, graphics::par("pin")[1])
      }
      mtext(text, side, line, ...)
    }, .package = "graphics")
  x <- data.frame(ID = "A", datetime = 1:4, depth = c(2, 10, 170, 300),
                  temp = 20:23, oxygen = 230:233, speed = 0.12345)
  bins <- list(depth = c(0, 100, 200, 400), temp = 20:24, oxygen = seq(220, 250, 10),
               speed = c(0.12344, 0.12346, 0.12348))
  .to_pdf(x, variable = names(bins), breaks = bins)
  expect_length(gaps, 4L)
  expect_true(all(gaps[1:3] > 0.35 & gaps[1:3] < 0.6))
  # The device may round the reduced font size for the wide custom bins.
  expect_true(gaps[4] > 0 && gaps[4] < 0.6)
  expect_equal(widths, rep(widths[1], 4L))
})

test_that("population percentages give each contributing deployment equal weight", {
  co <- list(A = data.frame(ID = "A", datetime = 1:10, depth = rep(5, 10), oxygen = 230, region = "north"),
             B = data.frame(ID = "B", datetime = 1:2, depth = rep(15, 2), region = "north"),
             C = data.frame(ID = "C", datetime = 1:4, depth = rep(15, 4), region = "south"))
  before <- grDevices::dev.list()
  out <- withVisible(plotTimeBudgets(co, c("depth", "oxygen"), group.by = "region",
                                     breaks = list(depth = c(0, 10, 20), oxygen = c(200, 250)),
                                     plot = FALSE, verbose = FALSE))
  expect_identical(grDevices::dev.list(), before)
  expect_false(out$visible)
  expect_named(out$value, c("deployments", "population"))
  p <- out$value$population
  expect_named(p, c("group", "variable", "phase", "bin_min", "bin_max", "bin_mid",
                    "n_deployments", "mean_pct", "sd_pct", "se_pct"))
  d <- p[p$group == "north" & p$variable == "depth", ]
  expect_equal(d$n_deployments, c(2L, 2L))
  expect_equal(d$mean_pct, c(50, 50))
  expect_equal(d$sd_pct, rep(stats::sd(c(0, 100)), 2))
  expect_equal(d$se_pct, c(50, 50))
  o <- p[p$variable == "oxygen", ]
  expect_equal(o$n_deployments, c(1L, 0L))
  expect_equal(o$mean_pct, c(100, NA))
  expect_true(all(is.na(o$sd_pct) & is.na(o$se_pct)))
  expect_false(anyNA(out$value$deployments$pct))
})

test_that("variable-specific bins override one another only for the named variables", {
  x <- data.frame(ID = "A", datetime = 1:6, depth = c(1, 2, 4, 9, 21, 33),
                  temp = seq(20, 22.5, 0.5), oxygen = seq(215, 240, 5),
                  oxygen_sat = 91:96, activity = 1:6)
  vars <- c("depth", "temp", "oxygen", "oxygen_sat", "activity")
  out <- plotTimeBudgets(x, vars, breaks = list(depth = c(0, 5, 35)),
                         bin.width = c(depth = 1, temp = 0.5, oxygen = 10),
                         n.bins = c(oxygen = 9, oxygen_sat = 3), plot = FALSE, verbose = FALSE)
  d <- out$deployments
  expect_identical(unique(d$variable), vars)
  expect_equal(d$bin_min[d$variable == "depth"], c(0, 5))
  expect_equal(d$bin_min[d$variable == "temp"], seq(20, 22, 0.5))
  expect_equal(d$bin_min[d$variable == "oxygen"], c(210, 220, 230))
  expect_equal(d$bin_min[d$variable == "oxygen_sat"], pretty(c(91, 96), 3)[-length(pretty(c(91, 96), 3))])
  expect_equal(d$bin_min[d$variable == "activity"], head(pretty(c(1, 6), 15), -1))
  expect_true(all(abs(tapply(d$pct, d$variable, sum) - 100) < 1e-8))
  # A single named width must leave depth on its surface-fine defaults.
  d <- plotTimeBudgets(x, vars, bin.width = c(temp = 0.5), plot = FALSE, verbose = FALSE)$deployments
  expect_equal(d$bin_min[d$variable == "depth"], c(0, 2, 4, 6, 8, 10, 15, 20, 30))
})

test_that("invalid view, ordering, page size and bin specifications fail before rendering", {
  x <- data.frame(ID = "A", datetime = 1:6, depth = 1:6, temp = 11:16)
  run <- function(...) plotTimeBudgets(x, c("depth", "temp"), plot = FALSE, verbose = FALSE, ...)
  expect_error(run(view = "heatmap"), "arg")
  expect_error(run(order.by = "median", order.metric = "oxygen"), "order.metric")
  expect_error(run(max.per.page = 0), "max.per.page")
  expect_error(run(max.per.page = 2.5), "max.per.page")
  expect_error(run(breaks = list(c(0, 4, 10))), "breaks")
  expect_error(run(breaks = list(depth = c(5, 5))), "breaks")
  expect_error(run(bin.width = c(depth = 1, depth = 2)), "bin.width")
  expect_error(run(bin.width = c(depth = 1, 2)), "bin.width")
  expect_error(run(bin.width = c(oxygen = 1)), "bin.width")
  expect_error(run(n.bins = c(temp = 1)), "n.bins")
  expect_error(run(n.bins = c(3, 5)), "n.bins")
  expect_error(plotTimeBudgets(x[1, ], plot = FALSE, verbose = FALSE), "enough usable")
})

test_that("every view returns the same budgets for files and in-memory deployments", {
  co <- list(A = .mk_tad("A", seq_len), B = .mk_tad("B", seq_len))
  co$A$oxygen <- co$A$temp * 10
  files <- vapply(co, function(tag) {
    path <- tempfile(fileext = ".rds")
    saveRDS(tag, path)
    path
  }, character(1))
  pf <- tempfile(fileext = ".pdf")
  on.exit(unlink(c(files, pf)), add = TRUE)
  run <- function(data, ...) plotTimeBudgets(data, c("depth", "temp", "oxygen"), diel = TRUE,
                                             plot = FALSE, verbose = FALSE, ...)
  ref <- run(co)
  for (v in c("population", "deployments", "stacked")) {
    out <- run(files, view = v, max.per.page = 1, plot.file = pf)
    expect_identical(out, ref)
    expect_gt(file.size(pf), 0)
  }
  expect_equal(unique(ref$population$n_deployments[ref$population$variable == "oxygen"]), 1L)
})

test_that("day and night count available deployments separately, including an entirely absent phase", {
  mk <- function(id, t) data.frame(ID = id,
    datetime = as.POSIXct("2024-06-01", tz = "UTC") + t * 3600,
    depth = rep(c(5, 15), length.out = length(t)), lon = 0, lat = 0)
  x <- list(A = mk("A", c(0, 1, 12, 13)), B = mk("B", 12:13))
  out <- .to_pdf(x, diel = TRUE, view = "stacked", max.per.page = 1L)$res
  expect_true(all(abs(stats::aggregate(pct ~ phase + id, out, sum)$pct - 100) < 1e-8))
  pop <- plotTimeBudgets(x, diel = TRUE, plot = FALSE, verbose = FALSE)$population
  expect_equal(unique(pop$n_deployments[pop$phase == "night"]), 1L)
  expect_equal(unique(pop$n_deployments[pop$phase == "day"]), 2L)
  expect_true(all(is.na(pop$se_pct[pop$phase == "night"])))
  expect_true(all(pop$se_pct[pop$phase == "day"] == 0))
  pf <- tempfile(fileext = ".pdf")
  on.exit(unlink(pf), add = TRUE)
  day <- plotTimeBudgets(x["B"], diel = TRUE, plot = FALSE, plot.file = pf, verbose = FALSE)
  missing <- day$population$phase == "night"
  expect_true(any(missing))
  expect_true(all(day$population$n_deployments[missing] == 0L))
  expect_true(all(is.na(day$population$mean_pct[missing])))
  expect_identical(unique(day$deployments$phase), "day")
})

test_that("stacked pages repeat full group means, respect median order and keep empty panels aligned", {
  co <- list(A = data.frame(ID = "A", datetime = 1:4, depth = c(2, 2, 12, 12), temp = 21),
             B = data.frame(ID = "B", datetime = 1:4, depth = 15, temp = 19),
             C = data.frame(ID = "C", datetime = 1:4, depth = 5),
             D = data.frame(ID = "D", datetime = 1:4, depth = 2, temp = 23))
  seen <- list()
  panel <- nautilus:::.tadProfilePanel
  testthat::local_mocked_bindings(.tadProfilePanel = function(...) {
    a <- list(...)
    panel(...)
    seen[[length(seen) + 1L]] <<- list(title = a[[8L]], subtitle = a[[10L]],
                                      all = a[[2L]]$all, x = graphics::par("usr")[1:2])
  }, .package = "nautilus")
  .to_pdf(co, variable = c("depth", "temp"), view = "stacked", group.by = c(A = "x", B = "x", C = "x", D = "y"),
          max.per.page = 2, order.by = "median", order.metric = "temp",
          breaks = list(depth = c(0, 10, 20), temp = c(18, 20, 24)))
  expect_length(seen, 14L)
  titles <- vapply(seen, function(a) sub(" .*", "", a$title), character(1))
  expect_equal(titles, rep(c("Population", "B", "A", "Population", "C", "Population", "D"), each = 2))
  expect_equal(seen[[1]]$all$mean, c(50, 50))
  expect_identical(seen[[1]], seen[[7]])
  expect_identical(seen[[2]], seen[[8]])
  expect_equal(seen[[1]]$subtitle, "n = 3")
  expect_equal(seen[[2]]$subtitle, "n = 2")
  expect_equal(seen[[3]]$subtitle, "4.0 s")
  expect_null(seen[[10]]$all)
  expect_equal(seen[[11]]$subtitle, "n = 1")
  expect_true(all(vapply(seen, function(a) identical(a$x, seen[[1L]]$x), logical(1))))
})

test_that("deployment pages wrap without losing IDs and can use local scales", {
  groups <- list(a = letters[1:8], b = letters[9:10])
  grid <- nautilus:::.tadPages(groups, 1L, "deployments", NULL)
  expect_equal(grid$nc, 3L)
  expect_equal(vapply(grid$pages, nrow, integer(1)), c(6L, 2L, 2L))
  expect_equal(unlist(lapply(grid$pages, function(page) page$id)), letters[1:10])
  pop <- nautilus:::.tadPages(groups, 2L, "population", 1L)
  expect_length(pop$pages, 2L)
  expect_true(all(is.na(pop$pages[[1L]]$id)))

  x <- data.frame(tag = rep(c("B", "A"), each = 4), timestamp = 1:8, depth = c(2, 4, 12, 14, 2, 2, 2, 2))
  seen <- list()
  panel <- nautilus:::.tadProfilePanel
  testthat::local_mocked_bindings(.tadProfilePanel = function(...) {
    panel(...)
    seen[[list(...)[[8L]]]] <<- graphics::par("usr")[2]
  }, .package = "nautilus")
  run <- function(...) .to_pdf(x, view = "deployments", id.col = "tag", datetime.col = "timestamp",
                               max.per.page = 1L, breaks = c(0, 10, 20), ...)
  run(order.by = "input")
  expect_named(seen, c("B", "A"))
  expect_equal(seen$B, seen$A)
  seen <- list()
  run(same.scale = FALSE)
  expect_named(seen, c("A", "B"))
  expect_equal(seen$A, 2 * seen$B)
})
