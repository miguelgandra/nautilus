# nautilus <img src="inst/resources/nautilus-logo.png" align="right" width="110" alt="nautilus logo" />

<!-- badges: start -->
[![Project Status: WIP](https://img.shields.io/badge/status-WIP-orange)](https://www.repostatus.org/#wip)
[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![R-CMD-check](https://github.com/miguelgandra/nautilus/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/miguelgandra/nautilus/actions/workflows/R-CMD-check.yaml)
<!-- badges: end -->
<!-- CRAN badge omitted until the package is published; www.r-pkg.org 500s for packages not yet on CRAN.
     Re-add on acceptance:
     [![CRAN status](https://www.r-pkg.org/badges/version/nautilus)](https://CRAN.R-project.org/package=nautilus) -->

**nautilus** is an R package for processing, quality-controlling and analysing
high-resolution archival biologging data. It provides a reproducible workflow that
transforms raw recordings from multi-sensor animal-borne tags into analysis-ready datasets
for behavioural, ecological and movement analyses.

Modern archival tags record multiple sensors simultaneously, often at tens or hundreds of
samples per second. However, the path from raw recordings to ecological insight is long:
data must be trimmed to the period when the tag was on the animal, screened for sensor
issues, corrected for tag orientation, and prepared before derived metrics can be reliably
interpreted. nautilus standardises this workflow in one place, while documenting the
processing steps required to transform raw sensor streams into consistent and reproducible
datasets.

The package reads archival exports from **CATS**, **CEiiA**, **Little Leonardo** and **TechnoSmart**
and standardises the sensor channels each logger records. It also accepts datasets already
available in R. It can integrate positions and wet/dry
records from co-deployed **Wildlife Computers** satellite tags, align onboard camera
footage with sensor recordings, and combine multiple data sources into a unified workflow
for downstream analyses. nautilus was originally developed around CATS Diary and Camera
tags deployed in towed **PILOT** packages
([Fontes et al., 2022](https://doi.org/10.1186/s40317-022-00310-1)), but the workflow is
designed to be applicable to a broad range of archival biologging datasets.

The package is intended for researchers working with high-frequency biologging data,
including ecologists, movement ecologists and behavioural scientists analysing
animal-borne sensor records.

> **Status.** nautilus is under active development ahead of its first release. The public
> API is stabilising but may still change.

<br/>

## The workflow

Every deployment follows the same **core sequence** &mdash; prepare, clean, orient &mdash;
which converges on a single call, `processTagData()`, returning one self-describing
`nautilus_tag` object. From there the analysis **branches** according to your scientific
question, so you only run the parts you need.

<p align="center">
  <img src="man/figures/nautilus-pipeline.png" width="820"
       alt="The nautilus workflow. Deployment metadata and raw tag data, optionally joined by a co-deployed satellite tag, flow through three core stages: 1, prepare and import; 2, clean and quality-control; 3, orient and calibrate. A parallel video track prepares onboard footage and feeds the orientation review. The core stages converge on processTagData(), which returns an analysis-ready nautilus_tag object and then branches into five optional analyses: summaries and figures, dive analysis, behaviour and kinematics, movement tracks, and video and annotation. A utilities strip provides metadata and audit-trail access throughout." />
</p>

The [Getting Started guide](#learning-more) walks through this diagram end to end on a real
deployment.

<br/>

## Organising a project

nautilus does not enforce a specific project layout, but `importTagData()` expects the
raw files from each deployment to have their own folder, with files grouped by tag or
data source. This example uses the CATS/CEiiA folder layout.

The `data/` folder name is not required; it is simply used here as the recommended
import root.

```
my-study/
├── deployments.csv          # deployment metadata table
├── data/
│   ├── PIN_01/              # one folder per deployment ID
│   │   ├── CMD/             # multi-sensor tag files
│   │   │   ├── xxxxx-Multisensor22Splash52.csv
│   │   │   └── ...
│   │   └── SPOT/            # satellite tag files
│   │       ├── xxxxx-Locations.csv
│   │       └── ...
│   ├── PIN_02/
│   │   ├── CMD/
│   │   │   ├── xxxxx-CameraCMD134Spot98.csv
│   │   │   └── ...
│   │   └── MiniPAT/
│   │       ├── xxxxx-Locations.csv
│   │       └── ...
│   └── ...
└── video/                   # optional: onboard footage
    └── PIN_02/
        ├── video_001.mp4
        └── ...
```

Each deployment folder must be named after the deployment ID used in your metadata
table. This allows nautilus to associate raw files with the corresponding deployment
information.

| Export | `format` | Primary sensor files |
| --- | --- | --- |
| CATS / CEiiA | `"cats"` (default) | Multi-sensor `.csv` files in `sensor.subdirectory`, which defaults to `CMD`. |
| Little Leonardo | `"little_leonardo"` | `_A.txt` and optional `_DT.txt` in the sensor subdirectory or deployment folder. Supply the recording start through the `data_start` metadata role. |
| TechnoSmart | `"technosmart"` | One matching archival `.csv`. The reader checks the configured sensor subdirectory, then the deployment folder, then its immediate subdirectories. Set `timezone` to the logger clock's zone. |

Use `format = "auto"` to detect stock exports by deployment. A mapped `tag_format` metadata
value selects the reader for that deployment.

CEiiA LITE optode exports supply dissolved oxygen as `oxygen` (µmol/L) and `oxygen_sat`
(% air saturation). For the JAM archive layout use `sensor.subdirectory = "data"`. Oxygen stays
sparse through regularization and processing, with empty time bins left as `NA`. Access source
readings, timestamps and logger QC flags in `getTagMetadata(tag)$ancillary$oxygen_qc$data`.
Both channels can be used in dive metrics, deployment summaries and environmental plots.

By default, the metadata table is treated as the expected study roster. Deployments
without a matching folder are reported and recorded in the shared exclusions log; use
`missing.deployments = "ignore"` for an intentional partial import. Exclusion-log updates
are scoped to the deployments in each call, so partial reruns do not erase unrelated
records.

Inside each deployment folder, create one subfolder for each available data source.
The names shown above (CMD, SPOT, MiniPAT, etc.) are examples only and can be adapted
to your own file organisation: the multi-sensor folder is read from
`sensor.subdirectory` (default `"CMD"`), and a co-deployed satellite tag folder is
detected automatically, or named explicitly with `wc.subdirectory`.

Deployments do not need to contain the same data sources. For example, one deployment
may include a multi-sensor tag and satellite tag, while another may contain only the
multi-sensor data.

Onboard video sits under its own root, passed separately to `getVideoMetadata()`, since
footage is usually much larger than the sensor records and often kept on another drive. If a CATS
sidecar shows that its device/video clock differs from sensor data explicitly logged and imported in UTC,
`getVideoClockCorrections()` produces a reviewable correction table that can be passed to
`getVideoMetadata(clock.corrections = ...)`; the applied seconds and their source remain in the
returned video metadata.

Pass one deployment root per `video.folders` path; each root is searched recursively, so footage in a
child such as `PIN_CAM_31/MP4` is discovered while the ID remains `PIN_CAM_31`. If the paths themselves
must point at generic media directories, name them explicitly—for example
`c(PIN_CAM_31 = "/videos/PIN_CAM_31/MP4")`—and those names become the deployment IDs.

The deployment table is the main metadata file linking your raw files to deployment
information. It should contain one row per deployment and can use your existing column
names. Use `metadataColumns()` to map your columns to the roles expected by nautilus;
biological attributes such as `size` are passed through its `traits` argument rather
than mapped to a role.

IDs name attachment episodes, independently of `animal_id`, package and logger identities.
They are character keys: whitespace is normalized, while case and leading zeros are preserved.
`buildTagData()` requires existing row IDs, metadata IDs and an explicit `id` to agree; it
rejects mixed or missing row IDs rather than relabelling them. Correct the source identities
before construction when a label needs to change.

Construction, QC and import share metadata normalization. Factor coordinate labels and numeric
text become geographic values, and supplied positions must be complete longitude/latitude pairs
within valid bounds. Event times must already be POSIXct instants, with recovery and pop-up no
earlier than deployment. Sensor-only construction can omit these fields. Recovery remains a
separate event at `getTagMetadata(tag)$deployment$recovery_datetime`, also available in summaries.

| ID | tag_model | attach_time | lon | lat | size | deployment_type |
|----|-----------|-------------|-----|-----|------|-----------------|
| PIN_01 | CATS | 2022-10-13 13:50 | -28.6 | 38.5 | 10 | towed |
| PIN_02 | CATS | 2022-10-14 09:12 | -28.5 | 38.6 | 9.5 | towed |

<br/>

## What nautilus does

### 1 &middot; Prepare and import

Checks your deployment table before any data is read &mdash; identifiers, dates,
coordinates, tag models and sensor configuration &mdash; so that problems surface while
they are still cheap to fix. Column names in your own spreadsheet can be mapped onto the
roles nautilus expects, rather than the other way round. It then reads each animal's raw
sensor files, standardises channel names and units, and merges in the positions and
wet/dry record of a co-deployed satellite tag where one exists. Each animal ends up as a
single object holding its data and its description.

`checkDeploymentMetadata()` &middot; `metadataColumns()` &middot; `importTagData()` &middot; `buildTagData()`

### 2 &middot; Clean and quality-control

Automatically identifies the period when the tag was attached to the animal, removes
handling and recovery periods, regularises sampling intervals, and performs extensive
quality-control checks before any downstream analysis. Every sensor channel is screened
for the faults that occur in practice &mdash; dead or duplicated channels, saturation,
spikes, dropouts, implausible readings and mechanical interference &mdash; and satellite
positions are screened for impossible speeds and distances.

Findings are reported first and acted on only if you ask. Nothing is quietly altered, and
everything that was found stays with the dataset, so you can inspect it later.

`filterDeploymentData()` &middot; `regularizeTimeSeries()` &middot; `checkSensorIntegrity()` &middot; `checkSensorQuality()` &middot; `filterLocations()` &middot; `issues()`

### 3 &middot; Orient and calibrate

Works out how the tag was actually oriented on the animal and rotates its X/Y/Z axes so
that they correspond to the animal's own body axes, then calibrates the magnetometer to
correct for distortion from the tag's electronics and housing, so that headings are
accurate.

A single deployment does not always contain enough varied movement to settle the
orientation on its own. When that happens, nautilus can pool the evidence across
deployments that shared the same physical tag package, and can confirm the result against
onboard video. Where the evidence genuinely is not sufficient, it declines to choose
rather than committing to a guess.

`checkTagMapping()` &middot; `consensusAxisMapping()` &middot; `reviewTagMapping()` &middot; `applyAxisMapping()` &middot; `calibrateMagnetometer()` &middot; `imputePaddleCalibration()`

### The single pivot &mdash; `processTagData()`

One call turns the cleaned, correctly-oriented record into the quantities most analyses
actually use: body pitch, roll and heading; dynamic body acceleration (ODBA and VeDBA) as
a proxy for activity and energy expenditure; swimming speed from a paddle wheel; and
vertical velocity, turning angle and jerk. Heading can be derived by either of two
established approaches, chosen to suit the deployment and compared in the orientation
vignette.

Vertical velocity uses local linear depth slopes with a five-second default window and a one-second
rate post-mean. Processing, axis mapping and dive analysis share the slope estimator; dive analysis
retains its duration- and noise-dependent windows. Stored depth remains unsmoothed.

Use `smoothingControl(depth = c(5, 2.5, 10))` to compare windows in one processing run. The first
remains `vertical_velocity`; additional estimates appear as `vertical_velocity_2.5s` and
`vertical_velocity_10s`. All share the one-second rate post-mean. Mounting corrections and downstream
defaults continue to use the first estimate.

For larger batches, `processTagData(..., n.cores = 4)` and
`calculateTailBeats(..., n.cores = 4)` opt into processing whole deployments in parallel.
The default `n.cores = 1` retains immediate sequential reporting. Parallel workers use one
data.table thread each unless specified; the joint budget must fit the available CPU allocation.
Install `foreach`, `doSNOW`, and `parallelly` for parallel execution. Messages, results, and
plots retain input order, and all graphics are drawn by the parent on the same devices.
For large file-backed batches, use `return.data = FALSE` with `output.dir` to limit memory use.

The result is an analysis-ready dataset that carries its own description and a complete
record of how it was made.

### Then branch by question

**Summaries and figures** &mdash; deployment and cohort summaries, depth
profiles, time budgets and comparisons of kinematic variables across
deployments, with a single function to set a consistent visual style.<br/>
`summarizeTagData()` &middot; `plotDepthProfiles()` &middot; `plotTimeBudgets()` &middot; `plotDistributions()` &middot; `plotTheme()`

Use `plotTimeBudgets(tags, variable = c("depth", "temp"), view = "stacked")` to
compare deployment profiles with the population mean. Each deployment contributes
equally to the mean for each variable and phase. Use `view = "deployments"` for
individual profiles or keep the default `"population"` for the mean and SE.
With `plot = FALSE` and no PDF path, the function returns the `deployments` and
`population` tables without drawing.

**Dive analysis** &mdash; detects vertical excursions and reduces each to one row of
metrics. A dive must pass a deeper threshold to begin and return above a shallower one to
end, so noise around a single cut-off cannot split one dive into many. The reference depth
is yours to choose: the surface for air-breathers, a rolling baseline for fish that never
surface, or an inverted reference for species that rest on the bottom.<br/>
`diveControl()` &middot; `detectDives()` &middot; `diveMetrics()` &middot; `plotDives()`

**Behaviour and kinematics** &mdash; estimates tail-beat frequency and amplitude as a
measure of swimming effort, builds sliding-window feature sets ready for behavioural
classification, detects candidate sustained heading rotations, and assigns samples to day,
night or twilight. Circling event tables can be overlaid on depth profiles and reconstructed
tracks through `events`, or mapped to samples with `annotateData()`. Assessment coverage
distinguishes no detection from unavailable evidence; heading rotations alone do not establish
foraging or closed spatial paths.<br/>
`calculateTailBeats()` &middot; `detectCircling()` &middot; `extractFeatures()` &middot; `getDielPhase()`

**Movement tracks** &mdash; reconstructs the animal's likely path from its heading and
speed, corrected towards satellite fixes where these exist, and tells you how far to trust
the result by holding fixes back and measuring the error against them. Tracks can be
summarised, mapped, and exported for state-space modelling.<br/>
`reconstructTrack()` &middot; `crossValidateTrack()` &middot; `trackMetrics()` &middot; `plotTracks()` &middot; `exportForSSM()`

**Video and annotation** &mdash; recovers each clip's start time (from the file name, or
by reading a burned-in clock when the file name does not carry one), aligns footage with
the sensor record, lets you score observed behaviours onto individual samples, and renders
sensor dashboards with or without footage.<br/>
`getVideoMetadata()` &middot; `filterVideoPeriod()` &middot; `annotateData()` &middot; `renderOverlayVideo()`

To preview the first 15 seconds of one processed deployment, use
`renderOverlayVideo(tag, "preview.mp4", end = min(tag$datetime) + 15)`.
Supply `video` and `video.start` to synchronise the dashboard with a camera recording.
The renderer uses the species catalog, defaulting to `"blue_shark"`.
Select a species directly with `orientation.model = "whale_shark"`;
`overlaySpeciesCatalog()` lists all 11 choices. Add `motion = overlayMotionControl()` to use the
selected model's motion profile. See the [species model guide](inst/examples/model-library.md).
The implementation groups shared 3D logic in
[`utils-3d-engine.R`](R/utils-3d-engine.R), and species definitions and numerical
data in [`utils-3d-models.R`](R/utils-3d-models.R).

<br/>

## Reproducibility

Every nautilus object carries its own metadata and an append-only processing history. Each
processing function records what it did, when, with which version of the
package, and with which settings. A saved dataset therefore describes itself: you can
recover the exact parameters that produced it months later, and write a methods section
from the file rather than from memory.

Public analysis and processing functions preserve caller-owned sensor tables and metadata,
including `data.table` objects supplied inside lists. Transformations work on independent
datasets; assign their return value to keep a change. Repeated references to the same table
in a batch are processed independently. Report-only sensor checks return findings without
adding processing history; `apply = TRUE` records curation in the returned dataset.
Returned datasets also own their nested metadata, so editing an output does not change its
input. File inputs are read one deployment at a time and are never overwritten unless an
output path explicitly targets them.

POSIXct timestamps and recording starts represent absolute instants. `buildTagData()` preserves
them when changing the display timezone; existing timestamp columns take precedence over
`start` and `sampling.rate`. To reinterpret incorrectly labelled logger timestamps deliberately,
use `time.mode = "clock"` and supply the actual logger zone. This operation records its source
zone and time shift in metadata. Raw imports interpret unqualified clock strings in `timezone`
and honor explicit timestamp offsets. A fixed logger offset such as `"+01:00"` stays fixed all
year; a civil zone such as `"Europe/Lisbon"` follows DST. Missing DST times are rejected, and
repeated times require explicit offsets or `ambiguous = "earliest"`/`"latest"`. Source-clock
provenance is stored separately from the display zone in `getTagMetadata(tag)$sensors$clock`.

Settings are grouped into named control objects (for example `orientationControl()`,
`integrityControl()`, `diveControl()`) rather than long argument lists, so a study's
processing choices can be defined once, stored, and reused across every deployment.

```r
getTagMetadata(tag)       # compact metadata summary; $ gives the complete fields
processingHistory(tag)   # every step applied, in order, with its settings
processingSummary(tags)   # a cohort-level overview

# Correct a passive descriptive trait without changing sensor data or processing history.
tag <- updateTagMetadata(tag, list(biometrics = list(sex = "F")))
```

<br/>

## Installation

Install the development version from GitHub:

```r
# install.packages("remotes")
remotes::install_github("miguelgandra/nautilus", build_vignettes = TRUE)
```

nautilus has a deliberately light dependency footprint and needs **no geospatial system
libraries** (no GDAL/GEOS/PROJ). A few *optional* branches use external tools when you
reach for them:

| Feature | Optional tool |
|---|---|
| Video re-encoding | [FFmpeg](https://ffmpeg.org/) |
| Sensor dashboards and video clips from `reviewTagMapping()` | FFmpeg on the system path and **processx** (>= 3.5.3). Rendering with footage also requires **av**. Install both with `install.packages(c("av", "processx"))`. |
| In-R video playback (`launchVideo()`) | [VLC](https://www.videolan.org/) |
| Reading a burned-in clock (`getVideoMetadata()`) | R package **tesseract** |

The fine-tuned camera-tag text-recognition model (~11 MB) is **not** bundled with the
package: it is downloaded on first use and cached locally, or you can fetch it ahead of
time with `installCamOcrModel()`. Offline, it falls back gracefully to the generic model.

<br/>

## A minimal pipeline

The core sequence is short and linear; each step reads a `nautilus_tag` and returns an
annotated one.

```r
library(nautilus)

# --- Core sequence: prepare, clean, orient ----------------------------------
deployments <- read.csv("deployments.csv")             # your deployment table
meta <- checkDeploymentMetadata(deployments)           # validate deployment metadata
tags <- importTagData(data.folders = list.dirs("tag-data", recursive = FALSE),
                      format = "auto",                # detect the reader per deployment
                      metadata = meta)

tags <- filterDeploymentData(tags)                     # trim to the on-animal period
tags <- regularizeTimeSeries(tags)                     # place on a regular time grid
tags <- checkSensorIntegrity(tags, apply = TRUE)       # screen every sensor channel

mapping <- consensusAxisMapping(checkTagMapping(tags)) # tag axes -> animal body axes
tags    <- applyAxisMapping(tags, mapping)
tags    <- calibrateMagnetometer(tags)                 # accurate headings

# --- The single pivot -------------------------------------------------------
tags <- processTagData(tags)                           # orientation, kinematics, speed

# --- Optional branches: choose by your question -----------------------------
summarizeTagData(tags)                                 # per-deployment overview
```

Large studies can run each stage straight to disk (`return.data = FALSE` plus an
`output.dir`) instead of holding every deployment in memory &mdash; each stage then returns
the file paths it wrote, which feed straight into the next. The Getting Started guide
covers both styles.

<br/>

<h2 id="learning-more">Learning more</h2>

- **Vignettes** &mdash; long-form guides shipped with the package. Start with *Getting
  Started with nautilus*, which introduces the pipeline, helps you choose a workflow, and
  runs a complete example. List them with:

  ```r
  browseVignettes("nautilus")
  vignette("getting-started", package = "nautilus")
  ```

- **Function reference** &mdash; every exported function is documented with runnable
  examples; open help with `?processTagData` (or any other function name).
- **Changelog** &mdash; see [`NEWS.md`](NEWS.md) for what is new in each version.
- **Worked scripts** &mdash; the [`tutorials/`](tutorials/) directory holds two complete,
  runnable examples: [*data processing*](tutorials/tutorial01%20-%20data%20processing.R),
  which takes a set of deployments through the whole workflow, and
  [*video re-encoding*](tutorials/tutorial02%20-%20video%20reencoding.R), which prepares
  onboard footage for analysis.

<br/>

## Citing `nautilus`

If you use nautilus in your research, please cite it as:

```r
citation("nautilus")
```

Until the accompanying methods paper is published, the recommended citation is:

> Gandra, M., Saraiva, B. M., Macena, B. C. L., Afonso, P., &amp; Fontes, J. (2026).
> nautilus: An R package for biologging data processing and analysis. GitHub.
> <https://github.com/miguelgandra/nautilus>

No version is quoted above on purpose: `citation("nautilus")` reads it from the package you
actually have installed, so that call is the single source of truth and cannot drift from this
file. Please include the version it reports.

<br/>

## Related publications

Work associated with the package, the tagging system it was built around, or the datasets it was
developed on:

> Fontes, J., Macena, B., Solleliet-Ferreira, S., Buyle, F., Magalh&atilde;es, R.,
> Bartolomeu, T., Liebsch, N., Meyer, C. &amp; Afonso, P. (2022). The advantages and challenges
> of non-invasive towed PILOT tags for free-ranging deep-diving megafauna. *Animal
> Biotelemetry, 10*(1), 39. <https://doi.org/10.1186/s40317-022-00310-1>

<br/>

## Getting help

Found a bug, or something unclear? Please
[open an issue](https://github.com/miguelgandra/nautilus/issues) with a small reproducible
example.

<br/>

## License

GPL (>= 3). See [`LICENSE.md`](LICENSE.md) for the full license text.
