# The deprecated entry point keeps its original positional arguments and data-frame return.
test_that("legacy profile calls warn once and still return the deployment table invisibly", {
  x <- data.frame(ID = "A", datetime = 1:6, depth = 1:6, temp = 11:16, sex = "F")
  pf <- tempfile(fileext = ".pdf")
  on.exit(unlink(pf), add = TRUE)
  expect_warning(old <- withVisible(plotTimeAtDepth(x, c("depth", "temp"), "sex", FALSE, "profile",
                                                     plot = FALSE, plot.file = pf, verbose = FALSE)),
                 "plotTimeBudgets", class = "deprecatedWarning")
  expect_false(old$visible)
  expect_gt(file.size(pf), 0)
  new <- plotTimeBudgets(x, c("depth", "temp"), group.by = "sex", plot = FALSE, verbose = FALSE)
  expect_identical(old$value, new$deployments)
  expect_error(suppressWarnings(plotTimeAtDepth(x, plot = FALSE)), "Nothing to plot")
  expect_error(suppressWarnings(plotTimeAtDepth(x, variable = c("depth", "temp", "oxygen"))), "one or two")
})

test_that("legacy heatmaps retain their own rendering and ignore the diel split", {
  x <- list(data.frame(ID = "A", datetime = 1:6, depth = 1:6, temp = 11:16),
            data.frame(ID = "B", datetime = 1:6, temp = 16:21))
  pf <- tempfile(fileext = ".pdf")
  on.exit(unlink(pf), add = TRUE)
  expect_warning(out <- plotTimeAtDepth(x, c("depth", "temp"), style = "heatmap", order.by = "median",
                                        diel = TRUE, plot = FALSE, plot.file = pf, verbose = FALSE),
                 "plotTimeBudgets")
  expect_gt(file.size(pf), 0)
  expect_equal(unique(out$phase), "all")
  expect_setequal(unique(out$id), c("A", "B"))
  txt <- cli::cli_fmt(suppressWarnings(plotTimeAtDepth(x, "temp", style = "heatmap", diel = TRUE,
                                                      plot = FALSE, plot.file = pf, verbose = "normal")))
  expect_true(any(grepl("ignored", txt)))
})
