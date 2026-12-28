# Changelog

## [2.0.0] - 2026-12-28

### Breaking
- `DataManifest.sync()` takes keyword arguments only. `dm.sync(True)` worked in 1.3.0 and now raises
  `TypeError`; write `dm.sync(fast=True)`.
- `DataManifestWriter.add_external()` raises `TypeError` for unknown keyword arguments. They were silently
  ignored before. `s3_uri=` still works, with a `DeprecationWarning`.
- Fresh S3 downloads are verified before they enter the cache: size always, MD5 when the record has one, even
  with `fast=True`. A mismatch raises `FileMismatchError` and leaves no file in the cache. `sync()` reports it
  inside its aggregate `RuntimeError`. `sync_record()`/`sync_and_get()` raise it directly.
- Fresh HTTP(S) downloads also check size.

### Added
- `DataManifest(path, checkout_prefix=..., local_cache_prefix=...)` opens a manifest without a `.local_config`,
  including from a read-only location. Pass both or neither (unlike `checkout()`, which lets
  `local_cache_prefix` fall back to `LOCAL_DATA_MIRROR_PATH` or a tmp directory; that fallback is intentionally
  not offered here).
- `DataManifestWriter.batch()`: defers manifest saves to one save when the outermost block exits, including
  when the block raises — the exception that escapes `batch()` is the original one, not a save failure, unless
  the deferred save itself also fails, in which case the save's exception escapes instead, with the original
  exception attached as its `__context__`.
- All exception classes import from `datamanifest`.
- Since 1.3.0: `sync(keys=...)`, `UnknownKeyError`, `find_prefix()`, `sync_prefix()`, `sync_glob()`, and
  `dm sync --prefix/--glob`.

### Changed
- The `sync()` failure message reads "Failed to sync N of M record(s)" (was "Failed to sync N record(s)").
- `sync(keys=...)` ignores duplicate keys.
- Fresh S3 downloads set `TransferConfig().preferred_transfer_client = "classic"`, opting out of the CRT
  client boto3 may otherwise pick on supported EC2 instance types. No new boto3 requirement: the attribute is a
  no-op on boto3 versions with no CRT support.
- Cold S3 downloads buffer up to about 80 MiB in memory per in-flight object (10 chunks of the 8 MiB
  multipart chunk size), to get ordered writes without seeking. The ceiling is per download, not per byte: a
  60 GiB object peaks at 187 MiB resident, while 8 concurrent downloads need 784 MiB against 276 MiB in 1.3.0.
  Throughput is unchanged (MD5 costs about 3%). Lower `sync(max_workers=...)` where a process has a memory cap
  near 1 GiB. See `scripts/benchmark_cold_download.py`.
- Downloaded cache files and healed checkout symlinks are installed from a `.dm-tmp-*` temp file created next
  to the final path. A crash can leave one behind in the cache or checkout tree; it is safe to delete when no
  sync is running.
- An HTTP cold download whose content changed length now raises `FileMismatchError` with "Size mismatch"
  instead of "MD5 mismatch". Callers matching the message text should match `FileMismatchError` instead.

### Fixed
- Concurrent cold fetches of one key no longer fail with "already exists (this is unexpected)".
- Concurrent creation of the same checkout symlink no longer raises `FileExistsError`; every racer pointed at
  the same target succeeds. A symlink that currently resolves to a different target raises `FileMismatchError`
  instead of being replaced.
- Downloaded cache-file permissions are set before the file is renamed into place, so a racing user's file is
  never chmod-ed. The writer-side install paths (`add`/`update`'s local-cache copy, `add_external`'s HTTP
  branch) still chmod after install; unchanged.
- The README claimed file-system locks. datamanifest uses no file locks.
- A failed `add`, `update` or `add_external` no longer leaves a half-built record in the manifest. Before this
  fix, a failed upload or download left a record with no `s3_version_id` (or, for `add_external`, a record the
  caller saw fail); a later save wrote it, and the manifest could never be reopened.
- A checkout symlink is no longer falsely reported as pointing to the wrong target when the cache prefix itself
  is reached through a symlinked directory.

Releases before 2.0.0 are not recorded here; see the git tags `v1.0.1`–`v1.3.0`.
