# Osprey Worker

Osprey is a system that checks the images produced by vendors in mass
digitization projects by the Collections Digitization program of the
Digitization Program Office, OCIO, Smithsonian.

![DPO Logo](https://github.com/Smithsonian/Osprey_Worker/assets/2302171/c45ba5d7-450f-4a06-84fd-6c2551dd21b8)

https://dpo.si.edu/

This repo contains the command line program `osprey_worker` that runs the checks on
the files from digitization projects. The program communicates with 
the Dashboard via an API.

Related repos:

 * https://github.com/Smithsonian/Osprey - Osprey Dashboard 
 * https://github.com/Smithsonian/Osprey_Worker/

## Layout

| Path | Purpose |
|------|---------|
| `osprey_worker.py` | Entry point |
| `regenerate_previews.py` | Regenerate previews for one already-registered folder (see [below](#regenerating-previews-for-one-folder)) |
| `vlm_review.py` | Run only the VLM visual review for one already-registered folder (see [below](#visual-review-with-a-vlm)) |
| `worker/` | Validation pipeline, API client, previews, validators |
| `logutil.py` | Main and worker-process logging |
| `openzoom/` | Deep Zoom tile generation for zoomable previews |
| `settings.py.template` | Configuration template (copy to `settings.py`) |

## Requirements

The program requires a modern version of Linux and Python 3.10 or newer (`settings.py` uses
`str | None` annotations; MD5 hashing uses `usedforsecurity=False`, 3.9+). It has been used with Ubuntu 23 and 
RHEL 8. A server running [Osprey](https://github.com/Smithsonian/Osprey) is also required to write the data to.

To install the Python requirements, use pip:

```python
pip install -r requirements.txt
```

Python packages:

 * xmltodict
 * Pillow
 * requests

External programs (must be on PATH or configured in `settings.py`):

 * [JHOVE](https://jhove.openpreservation.org/)
 * [ImageMagick](https://imagemagick.org/) (`identify`)
 * [exiftool](https://exiftool.org/)
 * `zip` (used to compress logs after each run)

## Configuration

Rename `settings.py.template` to `settings.py` and set at minimum:

 * `project_alias`, `api_url`, `api_key` — dashboard connection
 * `project_datastorage` — ingest folder containing one subdirectory per deliverable
 * `jpg_previews` — output path for JPG previews (thumbnails, optional full-size, optional Deep Zoom)
 * `main_files`, `raw_files`, `md5_file` — expected file extensions
 * `num_workers` — parallel processes for per-file work
 * `api_workers` — concurrent API POSTs when flushing worker results (default 8)
 * `zoom_workers` — max concurrent Deep Zoom jobs across workers (default 4; only when `deepzoom_previews` is True)
 * `deepzoom_previews` — generate Deep Zoom `.dzi` tiles for dashboard zoom UI (default False); also sets folder `preview_type` to `dzi` (otherwise `iiif`) when folder processing completes
 * `tar_previews` — archive Deep Zoom tiles into a single tar and remove the tiles folder; rarely needed (default False)
 * `regenerate_previews` — force preview rebuild when outputs exist (default False)
 * `preview_staging` — write previews via temp dir then move (default False, in-place)
 * `fullsize_jpg` — generate full-resolution JPEG per file (default True)
 * `profile_timing` — log per-phase elapsed times for diagnostics (default False)
 * `vlm_review`, `ollama_url`, `vlm_model` and the other `vlm_*` settings — visual review on an Ollama server (default off; see [below](#visual-review-with-a-vlm))
 * `sequence`, `sequence_split` — required when the project enables sequence checks

See `settings.py.template` for all options.

## Running

```bash
python osprey_worker.py [--settings PATH] [--worker-set N]
```

 * `--settings` — path to `settings.py` (default: `$OSPREY_SETTINGS` or `./settings.py` in the current directory)
 * `--worker-set` — optional worker index. Worker `0` (or omitted) clears pending dashboard state at startup; other workers wait 20 seconds before processing.

For container deployment, see [RUNNING.md](RUNNING.md).

Logs are written under `logs/`:

 * Main run: `logs/{project_alias}_w{N}_{timestamp}.log` (or without `_w{N}` when no worker set)
 * Parallel file workers: `logs/workers.log`

Logs are zipped automatically when the script exits.

## Preview encoding and bit depth

JPEG holds only 8-bit grayscale or 8-bit 3-channel data, so sources in other
modes are converted before the thumbnails, full-size JPEG and Deep Zoom tiles
are written (`normalize_for_jpeg` in `worker/previews.py`):

 * **16-bit grayscale** (Pillow mode `I;16`, `I;16B`, `I;16L`, `I;16N` or `I`)
   is rescaled from 0–65535 to 0–255. Converting these straight to `L`/`RGB`
   *clips* at 255 rather than rescaling, which turned a full-range scan into an
   almost entirely white image with no error reported, and made Deep Zoom fail
   with `cannot write mode I;16 as JPEG`.
 * **16-bit RGB and RGBA** TIFFs need no special handling — Pillow already
   scales them to 8-bit channels when the file is opened.
 * **Floating-point** samples (mode `F`) have no canonical range and are scaled
   from the actual minimum and maximum present in the image.
 * **Palette, CMYK, LAB, RGBA, LA, 1-bit and YCbCr** are converted with
   Pillow's `convert()`. Conversion happens *before* resizing, since resampling
   a palette image interpolates palette indices rather than colours.
 * The source ICC profile is embedded in the output, except when the colour
   space changed (CMYK and LAB sources), where it no longer describes the
   pixels and is dropped.

A line is written to the worker log whenever a file's mode is rescaled, so
conversions are visible in `logs/workers.log`.

## MD5 verification

When `md5_required` is True, every file matching `main_files` (plus `raw_files` for
`raw_pair` projects and `data_files` if set) is checked against the folder's sidecar
file(s) ending in `md5_file` before any per-file processing. Implemented in
`worker/file_utils.py` (`validate_md5`).

Sidecar format is standard `md5sum` output, one entry per line:

```
<md5_hex>  <filename>      # text mode
<md5_hex> *<filename>      # binary mode (md5sum -b, most Windows tools)
```

 * Only the basename is matched; directory components in the sidecar are ignored.
 * Blank lines and lines starting with `#` are skipped. Hex case doesn't matter.
 * The folder fails if: no sidecar exists, a sidecar can't be read, a basename is
   listed twice, the entry count differs from the file count, a file has no entry,
   or any digest mismatches.

Hashing runs on the worker pool when `num_workers > 1`, one file per task
(`imap_unordered`, `chunksize=1`) so large and small files balance across workers.
Progress is logged on the first, last, and every 10th file. Digests are reused for
the `filemd5` API updates so files aren't hashed twice.

`hashlib.md5(usedforsecurity=False)` is used so hashing works on FIPS-enabled RHEL,
where plain `hashlib.md5()` raises `ValueError`.

## Visual review with a VLM

An advisory visual review of each file's preview by a vision-language model
(e.g. `qwen3-vl`) served by [Ollama](https://ollama.com/) on a separate
machine. Implemented in `worker/vlm.py`. It's off by default and can run two
ways:

 * **During folder runs:** set `vlm_review = True`. It runs once per folder in
   the main process, after the worker pool has finished the other checks and
   before the folder stats are calculated.
 * **For one folder only:** run `vlm_review.py` (below). No other checks run
   and folder status and stats are left alone.

Either way:

 * Sends each file's 800 px preview (`{preview base}/800/{file_id}.jpg`) to
   `/api/chat` with a JSON schema, `temperature: 0`, and up to `vlm_workers`
   requests at a time from this worker. If several workers share one server,
   set `OLLAMA_NUM_PARALLEL` on it for their combined `vlm_workers`.
 * Sends each result to the dashboard's update endpoint with property
   `vlm_review`, not `filechecks`, so it never affects folder stats, error
   badges or QC. Fields: `file_id`, `folder_id`, `value` (`ok` or `review`),
   `issues` (JSON list of `{type, severity, description}`) and `model`. The
   Osprey dashboard stores them in `files_vlm_review` /
   `transcription_files_vlm_review` (its `db/vlm_review.sql`).
 * Never fails the folder. If Ollama is unreachable or the model isn't pulled,
   the step is skipped with a warning. A failing image is retried once and then
   left without a result; after 5 failures in a row the step stops for that
   folder. If the dashboard rejects results (e.g. it doesn't support
   `vlm_review` yet), the review stops and the error is logged.
 * The default prompt lists the issue types in `ISSUE_TYPES`. Set
   `vlm_prompt_file` to describe what a correct capture looks like for the
   project.

On the Ollama server, set `OLLAMA_HOST=0.0.0.0:11434` so workers can reach it,
and restrict access: Ollama has no authentication, so firewall the port to the
worker hosts or put it behind a proxy with a token (`ollama_headers`).

### Reviewing one folder

```bash
python vlm_review.py [--settings PATH] <folder>
```

 * `<folder>` — the dashboard folder name, or a path ending in it. The folder
   must already be registered and have its 800 px previews; the source files
   aren't read, so they don't need to be on this machine.
 * Runs whether or not `vlm_review` is True. Needs `ollama_url` and `vlm_model`.
 * Exits non-zero if Ollama isn't usable or the dashboard rejects results.
 * Logs to `logs/{project_alias}_vlm_{timestamp}.log`.

## Regenerating previews for one folder

`regenerate_previews.py` (re)creates the JPG thumbnails, optional full-size JPG, and
optional Deep Zoom previews for a single folder, without re-running validation checks
(JHOVE, MD5, sequence, etc.) on it. Use it to fix previews for a folder that has
already been processed by `osprey_worker.py` — e.g. after a bad Deep Zoom run, or
after changing `deepzoom_previews`/`fullsize_jpg` in `settings.py`.

```bash
python regenerate_previews.py [--settings PATH] <folder>
```

 * `<folder>` — the folder to regenerate, given either as the dashboard folder name
   (e.g. `20240115_vendorname`) or as a path (relative to `project_datastorage`, or
   absolute)
 * `--settings` — path to `settings.py` (default: `$OSPREY_SETTINGS` or `./settings.py`)

Requirements:

 * The folder must already be registered in the dashboard (i.e. `osprey_worker.py`
   has processed it at least once) — the script looks up its `folder_id` and each
   file's `file_id` via the dashboard API and does not create new records.
 * Same Python/package requirements as `osprey_worker.py` (JHOVE/exiftool/ImageMagick
   are not needed by this script; only Pillow and `requests`).

Behavior:

 * Only files matching `settings.main_files` in the folder (searched recursively) are
   processed.
 * Whether existing preview artifacts are rebuilt or left alone follows
   `settings.regenerate_previews`, exactly like `osprey_worker.py` — set it to `True`
   in `settings.py` to force a full rebuild, or leave it `False` to only fill in
   missing/incomplete previews.
 * Runs in parallel across `settings.num_workers` processes (same as the main
   pipeline) when greater than 1, otherwise sequentially.
 * Writes to the same `logs/` folder as `osprey_worker.py` (`logs/{project_alias}_regen_{timestamp}.log`
   and `logs/workers.log`), zipped on exit.
 * Exits non-zero if any file's previews failed to generate, or if the folder or any
   file isn't found in the dashboard.

## License

Available under the Apache License 2.0. Consult the [LICENSE](LICENSE) file for details.
