# DataManifest

A lightweight Python tool and library for storing and versioning collections of bioinformatics data on S3. Files are managed as a local file tree with symlinks, backed by S3 with native versioning for safety and deduplication.

## Project Goals

- Provide a simple, file-tree-based interface to versioned data collections
- Enable fast checkouts via a shared local cache with symlink-based checkout directories
- Ensure data safety through MD5 verification and S3 versioning
- Support multiple concurrent checkouts sharing the same cache (e.g., Docker containers with a shared mount)

## Repository Layout

```
src/datamanifest/
  __init__.py          # Exports DataManifest, DataManifestWriter, and all exception classes
  datamanifest.py      # Core classes: DataManifest (read), DataManifestWriter (read/write),
                       #   RemotePath, DataManifestRecord, S3/HTTP helpers, validation,
                       #   conflict detection
  config.py            # Constants: MANIFEST_VERSION, SUPPORTED_MANIFEST_VERSIONS,
                       #   default file/folder permissions
  main.py              # CLI entry point (`dm` command) and subcommand dispatch
  _logging.py          # Custom logging setup, FileDescriptorLogger utility
tests/
  s3_helpers.py        # S3_TEST_BUCKET, run-scoped RUN_PREFIX, guarded purge helpers (refuse any
                       #   prefix outside RUN_PREFIX), mark_s3_touched()
  conftest.py          # Session-finish hook: purge every version/delete marker under RUN_PREFIX,
                       #   re-list, fail the run if anything remains
  test_datamanifest.py # Integration tests and unit tests for parsing/validation, R1/R3/R6/R7, batch(),
                       #   rollbacks. WARNING: S3_TEST_BUCKET = "karius-biomarker-data-assets" is the
                       #   live production assets bucket (~0.28 TB of real reference data); there is
                       #   no dedicated test bucket. All test objects live under RUN_PREFIX.
  test_cold_download.py       # Streaming size/md5 checks, overrun retry, multi-process and
                              #   thread races on the cache and checkout symlinks
  test_prefix_sync.py         # find_prefix/sync_prefix/sync_glob, sync(keys=...) (no S3)
  test_conflict_detection.py  # Tests for concurrent-writer conflict detection
  test_parallel_sync.py       # Tests for parallel sync
  data/
    data/              # Small test data files (BAM, BAI)
    genome/            # Reference FASTA
notebooks/
  tutorial.ipynb       # Usage tutorial
```

## Key Concepts

### Two-File System
Each manifest consists of two files:
1. **Manifest TSV** (`*.data_manifest.tsv`) — contains the header config (remote URI, cache suffix, version), column header, and records. The v3 TSV columns are: `key`, `s3_version_id`, `md5sum`, `s3_hash`, `size`, `source_uri`, `notes`. This file is portable/shareable.
2. **Local config** (`*.data_manifest.tsv.local_config`) — machine-specific: checkout prefix, local cache prefix, manifest version. Created by `checkout`.

### Three-Tier Storage
- **S3 remote** — canonical store; files stored at plain paths, versioned via S3 native versioning. Each upload returns a version ID recorded in the manifest.
- **Local cache** — files at `<local_cache_prefix>/<dirname(key)>/<file_hash>-<basename(key)>`, where `file_hash` is `s3_hash` when available, falling back to `md5sum`. The `s3_hash` is the S3 ETag, which for multipart uploads is *not* an MD5 — so code that assumes `md5sum` in the cache path will look up the wrong file for any row whose `s3_hash` differs from its `md5sum`. Multiple checkouts share the same cache.
- **Checkout directory** — symlinks into the local cache, providing a normal-looking file tree.

### Classes
- **`DataManifest`** — read-only access. Key methods: `sync(*, keys=None, fast, progress_bar, skip_remote_check, max_workers=8)` (parallel sync via ThreadPoolExecutor; **keyword-only**), `sync_record(key)`, `sync_and_get(key)`, `validate(fast)`, `validate_record(key)`, `get(key, validate)`, `keys()`, `values()`, `__iter__()`, `__contains__()`, `__len__()`. Context manager (`with DataManifest(...) as dm:`).
  - **Key matching — two modes, paired finder + syncer.** `glob(pattern)` / `sync_glob(pattern)` use `fnmatch`; `find_prefix(prefix)` / `sync_prefix(prefix)` use literal `str.startswith`. `glob_records(pattern, validate)` returns `DataManifestRecord`s. The two `sync_*` wrappers return the list of keys they matched; `sync()` returns `None`.
  - **`find_prefix` is deliberately NOT `glob(prefix + "*")`.** They return identical sets today because `fnmatch`'s `*` crosses `/` (unlike `glob.glob`), but they are kept independent so a future change to `glob()`'s semantics cannot silently alter `find_prefix`. `test_does_not_delegate_to_glob` guards this.
  - **Subset-sync semantics, deliberately asymmetric.** `keys=` is the primitive the wrappers funnel into. Unknown keys raise **`UnknownKeyError`** (a `KeyError` subclass, so existing `except KeyError` still works) — validated by set difference **up front, before any thread starts**, so a typo transfers zero bytes. `sync(keys=[])` is an explicit no-op; a prefix/glob that *matches* nothing raises `ValueError`. Empty prefix raises `ValueError` (`startswith("")` would match everything).
  - **Constructor:** `DataManifest(manifest_fname, *, checkout_prefix=None, local_cache_prefix=None)`. Both keywords → normalized/validated via `_init_checkout_prefix`/`_init_local_cache` and `.local_config` is not read (works for read-only manifests). Exactly one → `ValueError`. Neither → reads `.local_config` as before. No env/tmp fallback, unlike `checkout()`.
  - **Cold downloads are verified while streaming** (`_HashingWriter` → `.dm-tmp-*` temp → `_install_verified_tmp`): size always, md5 when recorded, regardless of `fast`. `fast` only skips the md5 of already-cached files.
- **`DataManifestWriter(DataManifest)`** — read-write: `add`, `update`, `delete` files (uploads to S3); `add_external(key, uri=None, notes="", *, s3_uri=None)` for referencing existing S3, HTTP, or HTTPS resources without re-uploading (unknown keywords → `TypeError`; `s3_uri=` is deprecated). Rewrites manifest TSV on each mutation with conflict detection (backup, compare, `.CONFLICT` file on concurrent-writer collision). Context manager. Accepts the same constructor keywords but still opens the manifest `"r+"`.
  - **`batch()`** context manager: `_save_to_disk` defers while `_batch_depth > 0` (sets `_batch_dirty`); the outermost exit saves once in `finally`, also on exception. `_batch_dirty` clears only after a successful save. Safe only because `_add_or_update` and `add_external`'s HTTP branch roll back `_data` (`except BaseException`) on failure; the rollback never wraps `_save_to_disk()` itself (a CONFLICT there means the content is already on disk).
- **Exports:** `datamanifest` exports `DataManifest`, `DataManifestWriter` and all 8 exception classes (`test_all_exceptions_exported` guards this).
- **Concurrency:** no file locks anywhere. Cache files and healed checkout symlinks are installed atomically from `.dm-tmp-*` temps next to the final path; a crash can leave one in the cache or checkout tree. Racing symlink creators with the same target all succeed; a different resolving target raises `FileMismatchError`. `_save_lock` is a `threading.Lock` for in-process saves only.
- **`RemotePath`** — dataclass for remote URIs. Supports `s3`, `http`, and `https` schemes, with optional `versionId` query parameter (for S3).
- **`DataManifestRecord`** — dataclass: `key`, `md5sum`, `s3_hash`, `size` (int), `notes`, `path`, `remote_uri` (RemotePath), `source_uri` (str, default `""`). Properties: `is_external` (`bool(source_uri)` — true for records added via `add_external`), `s3_version_id` (delegates to `remote_uri.version_id`).

## CLI (`dm`)

Entry point: `dm` (defined in `pyproject.toml` as `datamanifest.main:main`).

Subcommands: `create`, `checkout`, `sync`, `add`, `update`, `delete`, `add-s3`, `add-url`, `add-multiple`.

Global flags (`--verbose`, `--quiet`, `--debug`) must appear before the subcommand.

## Dependencies

Runtime: `boto3`, `tqdm`
Test: `pytest` (used but not declared in pyproject.toml)
Python: >= 3.7

## Running Tests

```bash
pytest --verbose tests/
```

**Use `tests/`, not `.`.** A bare `pytest .` also collects test files left in the conda build
tree under `output/`. Those are snapshots of an older suite and import names the module no
longer exports, so collection aborts before a single test runs. It is a build artifact, not a
code fault: `rm -rf output/` clears it, and the next `rattler-build` brings it straight back.
Scoping to `tests/` avoids it permanently.

From a git worktree, put the worktree's source first on the path so the installed package is not imported instead:

```bash
PYTHONPATH=src pytest tests/
```

As of 2026-12-28 the suite is **208 passed, 1 skipped** in ~36 s (134 `test_datamanifest` +
35 `test_prefix_sync` + 19 `test_conflict_detection` + 17 `test_cold_download` + 4 `test_parallel_sync`).

Tests require:
- AWS credentials with access to the `karius-biomarker-data-assets` S3 bucket (**this is the live production assets bucket**, not a throwaway test bucket — tests create temporary S3 objects keyed by git hash + random string and clean them up, but failures or interruptions leave orphaned objects in production)
- The bucket must have versioning enabled
- Tests create temporary S3 objects (keyed by git hash + random string) and clean them up

## Manifest Version

Current version: `3` (defined in `config.py`). Supported versions: `{"2", "3"}` (`SUPPORTED_MANIFEST_VERSIONS` in `config.py`). Both the manifest TSV header and local config must declare a version in the supported set. `DataManifestWriter` auto-upgrades v2 headers to v3 on open.

## Conventions

- Linting: flake8 with max line length 120 (see `.flake8`)
- Keys must be relative, normalized paths using `[A-Za-z0-9,_\-/\.]` characters
- Manifest filenames must end with `.data_manifest.tsv`
- File permissions default to `0660`, directory permissions to `2770` (setgid)
