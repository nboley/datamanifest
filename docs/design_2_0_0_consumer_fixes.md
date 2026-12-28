# Design: datamanifest 2.0.0 consumer fixes

- **Status:** Implemented in 2.0.0 (branch `dm-bugfixes`, commits `e72355a`..`abbce0e`).
- **Date:** 2026-12-28
- **Base:** branch `dm-bugfixes`, HEAD `5e95723` (v1.3.0 + 8 commits). Line numbers in §2-§3 refer to that base.
- **Scope rule:** clean but targeted. No new abstractions, knobs, env vars or refactors beyond what each
  requirement needs.
- **Implementation status:** P5, P1, P2, P3, P4, P6 implemented and reviewed (A-); test audit findings fixed.

Tags: **[Verified]** = read in this session at the cited location. **[Inferred]** = strong inference from code
read in this session. `datamanifest.py` means `src/datamanifest/datamanifest.py`. Third-party paths are relative
to `/opt/conda/envs/claude-mcp/lib/python3.13/site-packages` (boto3 1.44.18, s3transfer 0.19.3, no awscrt).

## 1. Problem

The consumer is `fragmentomics_tools`. It ships a manifest of external S3 records inside its installed, read-only
package. Users and AWS Batch shards fetch through it into a shared cache on `/efs` (NFS).

| Req | Problem |
|---|---|
| R1 | A manifest cannot be opened without a `.local_config` beside it, and a read-only package dir cannot hold one. |
| R2 | Bulk `add_external` rewrites the whole TSV once per record (173 records: 25.9 s, of which 2.9 s is HEAD requests). |
| R3 | `add_external` silently ignores unknown keyword arguments. |
| R4 | Fresh S3 downloads are not size- or md5-checked. |
| R5 | Concurrent cold fetches into a shared cache and checkout can fail spuriously. |
| R6 | Most exception classes are not importable from `datamanifest`. |
| R7 | `sync()` became keyword-only after v1.3.0, so the release is 2.0.0 and needs a CHANGELOG. |

Tests may use the production bucket `karius-biomarker-data-assets`. Every version and delete marker a run creates
must be purged, and the run must verify that nothing is left. The test IAM identity lacks
`s3:ListBucketMultipartUploads`/`s3:AbortMultipartUpload`; the purge and the post-purge check cannot see
incomplete multipart uploads and print one `AccessDenied` warning per run instead (accepted gap, §7.1, §9).

## 2. Current state (verified)

### R1: open path
- [Verified] `DataManifest.__init__(self, manifest_fname)` (`datamanifest.py:826`) opens the TSV read-only (828),
  reads the header (831-843), then sets `checkout_prefix`/`local_cache_prefix` from `_read_local_config` (846-855).
  `_read_records` uses `self.checkout_prefix` (812), so the prefixes must be set before line 858.
- [Verified] `_read_local_config` (664-700) raises `MissingLocalConfigError` with "Hint: You probably need to run
  checkout." (686, 688). Config values are assigned raw, with no normalization (848, 853).
- [Verified] `checkout()` (905-927) normalizes through `_init_checkout_prefix` (895-903: `abspath`,
  `validate_local_prefix`, `makedirs`) and `_init_local_cache` (869-893: same, plus `DEFAULT_FOLDER_PERMISSIONS`),
  then writes the config beside the manifest (916).
- [Verified] `DataManifestWriter.__init__(*args, **kwargs)` forwards to the parent (1157-1158) and reopens the
  manifest `"r+"` (1172).

### R2: persistence
- [Verified] `_save_to_disk` (1343-1356) takes the non-reentrant `threading.Lock` `self._save_lock` (1159) and
  calls `_save_to_disk_unlocked` (1358-1410). That writes and fsyncs a temp file, copies a backup, renames, reopens,
  runs conflict detection, and reserializes the TSV.
- [Verified] Callers: `sync_record` backfill (1186), `_add_or_update` (1516), `add_external` S3 (1594) and HTTP
  (1623), `delete` (1659). `add_external` therefore saves once per record.
- [Verified] `contextlib` is not imported (`datamanifest.py:1-18`).

### R3: `add_external` signature
- [Verified] `add_external(self, key, uri=None, notes="", **kwargs)` (1535). Only `s3_uri` is read from kwargs,
  with a `DeprecationWarning` (1543-1549). Neither given raises `TypeError` (1550-1551). Both given: the guard
  `uri is None and "s3_uri" in kwargs` is false, so `s3_uri` is ignored.
- [Verified] CLI callers pass positionally (`main.py:123`, `main.py:128`).

### R4: cold download
- [Verified] S3 cold branch (`datamanifest.py:539-573`) calls `remote_object.download_file(str(local_cache_path),
  ExtraArgs=extra_args)` (555-558) inside a `ResponseStreamingError` retry loop (552-571). It then runs `os.chmod`
  (573). It makes no size or md5 check.
- [Verified] A string target selects s3transfer's `DownloadFilenameOutputManager`
  (`s3transfer/download.py:155-192`). It writes to a sibling temp and renames on completion (`IORenameFileTask`,
  964-975). **A partial S3 download is never visible at the final cache path today.**
- [Verified] HTTP cold branch: `_download_http_to_file` (221-242) calls `_http_download_with_retry`, which streams
  into `mkstemp(dir=cache_dir)` (174) and hashes in the same loop (180-186). `_download_http_to_file` then checks
  md5 only (229), and renames and chmods (235-236). No size check.
- [Verified] `fast` affects only the already-cached branch (`check_md5sum=not fast`, 529-531).
- [Verified] s3transfer already retries `ResponseStreamingError` internally (`s3transfer/utils.py:44-50`,
  `download.py:861-877`, `num_download_attempts=5` at `manager.py:65`) and raises `RetriesExceededError` on
  exhaustion (878), which the outer loop does not catch. The outer loop at `datamanifest.py:553-566` therefore
  never fires for streaming errors; the overrun check added in §3 R4 is its only live use.

### R5: concurrency
- [Verified] Inside the "not cached" branch decided at 525, line 547-550 raises `RuntimeError("... already exists
  (this is unexpected)")`. A racing thread or process that installs the file between 525 and 547 triggers it. The
  check protects nothing, because the download installs by rename anyway.
- [Verified] `_update_local_checkout` (577-607): if the path resolves, a different target raises
  `FileMismatchError` (587-593). Otherwise it heals a dangling link that points elsewhere (597-605: readlink,
  nested-link guard, unlink), then calls `os.symlink` (607). Two racers can both reach 607. The loser gets an
  unhandled `FileExistsError`.
- [Verified] The compare at 589, `Path(local_path).resolve().as_posix() != local_cache_path`, resolves every
  symlink component of `local_path`, but `local_cache_path` is only `abspath`ed (`_init_local_cache`, 884). If
  the cache prefix itself is reached through a symlinked directory, this raises `FileMismatchError` for a
  correctly-linked file today, with no race involved. Pre-existing, not introduced by this design.
- [Verified] `sync(keys=...)` builds `target_keys = list(keys)` (1006) with no dedupe and submits one task per entry
  (1020-1023), so a duplicate key races itself.
- [Verified] S3 and HTTP cold paths chmod after the rename (573, 236). In a multi-user cache, another user's rename
  can land first, and `chmod` on a file you do not own raises `EPERM`.
- [Verified] `README.md:3` claims "file-system level locks". `docs/design-add-s3.md:804` says the writer "manages
  its own file lock lifecycle". No other lock claim exists in `README.md`, `CLAUDE.md`, `docs/*.md`, `notebooks/`
  or `src/` (grep `-i lock`, excluding `_save_lock`/`threading.Lock`). `src/` has no file locks.

### R6: exports
- [Verified] The only exception classes in the package: `MissingLocalConfigError` (74), `FileAlreadyExistsError`
  (77), `FileMismatchError` (81), `MissingFileError` (85), `KeyAlreadyExistsError` (89), `InvalidKey` (93),
  `InvalidPrefix` (97), `UnknownKeyError` (101). `main.py`, `_logging.py` and `config.py` define none
  (grep `^class`).
- [Verified] `__init__.py` exports `DataManifestWriter`, `DataManifest`, `UnknownKeyError`.

### R7: packaging
- [Verified] `pyproject.toml:7` `version = "1.3.0"`. `Makefile:4` derives `VERSION` from it, and `Makefile:76`
  passes `--variant pkg_version=$(VERSION)` to rattler-build, which `recipe/recipe.yaml:4` consumes. Bumping
  `pyproject.toml` is sufficient.
- [Verified] Tags `v1.0.1`–`v1.3.0` exist. No `CHANGELOG*` exists. `COORDINATION.http-external.md` is tracked
  (`git ls-files`). `.gitignore` has no `COORDINATION.*` or `STATUS.*` entry.
- [Verified] `boto3` is unpinned (`pyproject.toml:9`, `recipe/recipe.yaml:28`).

## 3. Proposed changes

### R1: caller-supplied checkout and cache locations

```python
def __init__(self, manifest_fname, *, checkout_prefix=None, local_cache_prefix=None):
```

- First statement, before the `open` at 828: if exactly one keyword is given, raise
  `ValueError("checkout_prefix and local_cache_prefix must be given together")`.
- Replace lines 846-855 with a simple branch:
  - Both given: `self.checkout_prefix = self._init_checkout_prefix(checkout_prefix)` and
    `self.local_cache_prefix = self._init_local_cache(local_cache_prefix, self.local_cache_path_suffix)`. Do not
    read `.local_config`, even if one exists. These are the helpers `checkout()` uses (914-915), so normalization,
    validation and directory creation match. [Verified] With a non-`None` prefix, `_init_local_cache` skips the
    env/tmp fallback (872-876).
  - Neither given: lines 846-855 unchanged.
- Append to both `MissingLocalConfigError` messages (686, 688): "or pass checkout_prefix= and local_cache_prefix=
  to DataManifest()".
- `DataManifestWriter` forwards the keywords with no change (1157-1158). It still needs a writable manifest (1172).
  Document: "use `DataManifest` for read-only manifests".
- Everything in `__init__` after the manifest `open` sits in one `try/except BaseException` that closes `self._fp`
  and re-raises, so a failed open (bad keyword prefix, missing or malformed `.local_config`) leaks no file handle.
- Note in the docstring: a relative prefix resolves against the cwd (`os.path.abspath`), and keyword values are
  validated, while values read from a `.local_config` are not (848, 853).
- Note in the docstring and the CHANGELOG that requiring both or neither is intentionally stricter than
  `checkout()`, where `local_cache_prefix` is optional and falls back to `LOCAL_DATA_MIRROR_PATH` or a tmp
  directory (869-876) if omitted. `DataManifest.__init__` offers no such fallback for either keyword: a
  read-only, no-`.local_config` open needs an explicit, caller-owned cache location, not an implicit tmp one.

### R2: `DataManifestWriter.batch()`

```python
@contextlib.contextmanager
def batch(self):
    """Defer manifest saves until the outermost batch() exits, then save once."""
    with self._save_lock:
        self._batch_depth += 1
    try:
        yield self
    finally:
        with self._save_lock:
            self._batch_depth -= 1
            if self._batch_depth == 0 and self._batch_dirty:
                self._save_to_disk_unlocked()
                self._batch_dirty = False
```

- `__init__` sets `self._batch_depth = 0` and `self._batch_dirty = False`.
- `_save_to_disk`: under `_save_lock`, if `self._batch_depth > 0`, set `_batch_dirty = True` and return. Otherwise
  behave as today. Every caller listed in §2 defers with no call-site change.
- The final save calls `_save_to_disk_unlocked` while it holds the lock, because `_save_lock` is not reentrant.
  `_batch_dirty` clears only after that call returns, so a failed final save (disk full, a permissions error)
  leaves it `True`: the in-memory mutation is not silently dropped, and a later save attempt still writes it.
  `_save_to_disk` itself also clears `_batch_dirty` after a successful depth-0 `_save_to_disk_unlocked()`, so a
  plain successful save after a failed batch save does not leave a stale dirty flag.
- On an exception inside the block, the `finally` still saves. This is sound only because `_add_or_update` and
  `add_external` (below) leave `_data` in a state that is always safe to save, even when they raise, and
  because the rollback never covers the save call itself: a conflict raised by `_save_to_disk_unlocked` means
  the new content is already on disk, so `_data` must not be rolled back to match.
- The deferral is per instance, not per thread. Document: "inside `batch()`, a mutating call returns before its
  change is on disk."

**`_add_or_update` rollback on upload failure.** `_data[key]` is set at 1501, before `_upload_to_s3` (1503).
Today, if the upload fails, `_data[key]` is left with an empty `s3_version_id` and no `source_uri`; the next
save writes a record that fails `_load_header`'s "s3_version_id is required" check (780-784), so the manifest
can never be reopened. This is a latent bug independent of `batch()` — any later save, even outside a batch,
would write the same broken record — and `batch()`'s finally-save makes it unconditional, since the exception
no longer has a chance to reach the caller before a save happens.

Capture `old_record = self._data.get(key)` after the checks at 1492-1498 and before the assignment at 1501, so
the `except` below has the prior record to restore on an `update`. Wrap only 1503-1514 — the upload, cache-copy,
old-symlink-unlink and checkout steps — not the `_save_to_disk()` call at 1516:

```python
old_record = self._data.get(key)
# 1500-1501 unchanged
try:
    # 1503-1514 unchanged
    ...
except BaseException:
    if is_update:
        self._data[key] = old_record
    else:
        self._data.pop(key, None)
    raise
self._save_to_disk()
```

`except BaseException`, not `except Exception`: a `KeyboardInterrupt` during the long `_upload_to_s3` step must
still roll back, or `batch()`'s `finally` saves the half-built record. `_save_to_disk()` stays outside the
`try`: `_save_to_disk_unlocked` can raise its own CONFLICT `RuntimeError` after `os.rename` has already put the
new content on disk (1373, 1389-1402), and by then the message "Your changes have been written to the
manifest" is already true — rolling `_data` back at that point would make memory disagree with disk, and the
next save would erase a key that is actually on disk. Inside `batch()` the save itself never raises until the
outermost block exits, so this distinction matters for both the `batch()` and non-`batch()` case.

Add two tests: inside `batch()`, one good `add`, then an `add` whose `_upload_to_s3` raises (monkeypatched). The
exception propagates, and the manifest that the `finally`-save wrote reopens cleanly and does not contain the
failed key. Second, the same but with `update`: the reopened manifest keeps the prior `s3_version_id` and
`md5sum` for the key, and the old checkout link still resolves — the unlink at 1512 runs after the upload, so
it never ran.

**`add_external` rollback on the HTTP branch.** The same hazard exists at 1615: `self._data[key] = record` runs
before the move-to-cache and checkout steps (1619-1622). Change `except Exception:` (1624) to
`except BaseException:` and pop the key before the existing cleanup:

```python
try:
    # 1619-1622 unchanged: store the record, move to cache, update the checkout symlink
    ...
except BaseException:
    self._data.pop(key, None)
    if os.path.exists(meta["local_path"]):
        os.unlink(meta["local_path"])
    raise
self._save_to_disk()
```

`_save_to_disk()` stays outside the `try`, for the same reason as the S3-writer rollback above: a CONFLICT
raised by the save means the new content is already on disk. The rollback only pops the key; it does not touch
`cache_path`. The cache is shared and content-addressed —
`cache_path` can already exist before this call (another manifest or checkout referencing the same content), or
a concurrent sync can install it, so deleting it on rollback can remove a file other checkouts still link to.
If `_update_local_checkout` (1622) raises after `shutil.move` has already installed the file, the installed
cache file stays; this is harmless and consistent with §9 item 11. Without the pop, a failed `add_external`
inside `batch()` leaves a record in `_data` that the `finally`-save persists, even though the caller saw the
call raise. The S3 branch (1593-1594) needs no rollback: it sets `_data[key]` and saves in the same two lines,
with no step in between that can fail.

### R3: `add_external` rejects unknown keywords

```python
def add_external(self, key, uri=None, notes="", *, s3_uri=None):
```

Replace `"s3_uri" in kwargs` / `kwargs.pop("s3_uri")` with `s3_uri is not None` / `s3_uri`. The
`DeprecationWarning`, the neither-given `TypeError`, and the both-given behavior (`s3_uri` ignored) stay as they
are today. Python raises `TypeError` for any other keyword.

### R4: streaming integrity check on cold downloads

**Mechanism.** Pass a write-only sink to `download_fileobj`, so s3transfer uses its in-order path:

- [Verified] boto3 `Object.download_fileobj(Fileobj, ExtraArgs=None, Callback=None, Config=None)`
  (`boto3/s3/inject.py:914-958`) requires only `write` (841).
- [Verified] s3transfer picks the first compatible manager in the chain at `download.py:304-309`. An object with no
  `seekable`, `seek` or `tell` is not seekable (`s3transfer/compat.py:49-70`), so it gets
  `DownloadNonSeekableOutputManager` (212-256, `is_compatible` = `hasattr(write)`).
- [Verified] At or above `multipart_threshold` (8 MiB, `manager.py:57`), ranged GETs stay parallel (395-416).
  Writes pass through `DeferQueue` (1045-1118), which releases only the chunk contiguous with `_next_offset`
  (1112-1117) and drops bytes already seen on a retry (1073-1092). One IO thread performs all writes
  (`manager.py:288-294`, `max_num_threads=1`).
- [Verified] Below the threshold, a single GET writes inline (`ImmediatelyWriteIOGetObjectTask`, 923-933), in
  order. See §9 item 1 for the retry case. That inline-write path applies to the default checksum
  configuration, which issues a HEAD first (`download.py:375-391`). When `client.meta.config.response_checksum_validation ==
  "when_required"`, there is no HEAD, and even small objects go through `_submit_first_chunk_request`
  (`download.py:362-373`) instead, a ranged `GetObjectTask` whose writes go through the same `DeferQueue` as the
  large-object path — still ordered and retry-safe, so correctness is unaffected either way.
- [Verified] With the default `auto`, boto3 picks the CRT client on optimized instances when awscrt ≥ 0.19.18 is
  installed (`boto3/s3/transfer.py:193-212`). The CRT writes to a file object through a different code path
  (`s3transfer/crt.py:934-943`) whose ordering this doc has not checked. Opt out with the attribute idiom boto3
  itself uses for `copy`:

  ```python
  _TRANSFER_CONFIG = TransferConfig()
  _TRANSFER_CONFIG.preferred_transfer_client = "classic"
  ```

  [Verified] `boto3/s3/inject.py:471-472` sets `preferred_transfer_client` as an attribute, not a constructor
  kwarg, immediately before `copy`'s own `create_transfer_manager` call. `TransferConfig.__setattr__`
  (`boto3/s3/transfer.py:374-380`) accepts any attribute name — it is a plain `object.__setattr__` with alias
  handling, not a validated field list — so this works on every installed boto3, including versions whose
  `TransferConfig.__init__` predates the `preferred_transfer_client` constructor keyword. [Inferred] On a boto3
  without the CRT opt-in (no `awscrt`, or a version before it existed), there is no CRT client to select, so the
  attribute is inert and `download_fileobj` uses the classic path regardless. No boto3 version floor and no
  pin follow from this.

**New private class**

```python
class _HashingWriter:
    """Write-only sink for download_fileobj. It has no seek/tell/seekable, so s3transfer
    delivers bytes in order. Hashes only when compute_md5 is true."""

    def __init__(self, fh, compute_md5):
        self._fh = fh
        self._md5 = hashlib.md5() if compute_md5 else None
        self.bytes_written = 0

    def write(self, data):
        if self._md5 is not None:
            self._md5.update(data)
        self._fh.write(data)
        self.bytes_written += len(data)
        return len(data)

    def hexdigest(self):
        return self._md5.hexdigest() if self._md5 is not None else None
```

**New private helper**, used by the S3 and HTTP cold paths:

```python
def _install_verified_tmp(tmp_path, final_path, record, bytes_written, md5_hex, resource_kind):
```

1. `bytes_written != record.size` → `FileMismatchError(f"Size mismatch for '{record.key}': expected
   {record.size} bytes, got {bytes_written}")`. (The S3 cold branch below only reaches this on the final
   attempt for an overrun; an underrun or a mismatch on any other attempt always raises here.) This check runs
   before the md5 check, so a file that is both the wrong size and the wrong content raises the size message.
2. `record.md5sum` and `md5_hex != record.md5sum` → `FileMismatchError(f"MD5 mismatch for '{record.key}': "
   f"expected '{record.md5sum}', got '{md5_hex}'. The upstream {resource_kind} resource may have
   changed.")`. The HTTP caller passes `resource_kind="HTTP"`, so existing callers that match on "MD5 mismatch"
   keep working and the sentence is unchanged from today (233: "The upstream HTTP resource may have changed.").
   The S3 caller passes `resource_kind="S3"`; this wording is new, since the S3 cold branch makes no md5 check
   today (see §7.3 R4 for the one existing test this check order changes).
3. `os.chmod(tmp_path, DEFAULT_FILE_PERMISSIONS)` (`mkstemp` creates 0600).
4. `os.replace(tmp_path, final_path)`.
5. On any exception in 1-4: `except BaseException:` unlink `tmp_path` (ignore `FileNotFoundError`), then re-raise.

**S3 cold branch** (replaces 547-573). The existing retry loop and its final message stay. Each attempt uses a
fresh temp file and writer. `bytes_written > record.size` is retried with no sleep (but still logged) on every
attempt but the last; the last attempt falls through to `_install_verified_tmp`, which raises
`FileMismatchError` instead of the generic `RuntimeError`:

```python
extra_args = {'VersionId': version_id} if version_id else {}
cache_dir = os.path.dirname(local_cache_path)
downloaded = False
for rr in range(retries):
    fd, tmp_path = tempfile.mkstemp(dir=cache_dir, prefix=".dm-tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            sink = _HashingWriter(fh, compute_md5=bool(record.md5sum))
            remote_object.download_fileobj(
                sink, ExtraArgs=extra_args, Config=_TRANSFER_CONFIG,
            )
        if sink.bytes_written > record.size and rr < retries - 1:
            _unlink_if_exists(tmp_path)
            logger.error(f"Overran expected size for '{remote_key}'; retrying (attempt {rr+1})...")
            continue
        _install_verified_tmp(tmp_path, local_cache_path, record, sink.bytes_written, sink.hexdigest(), "S3")
        downloaded = True
        break
    except botocore.exceptions.ResponseStreamingError:
        _unlink_if_exists(tmp_path)
        logger.error(...)          # existing message
        time.sleep(random.uniform(10, 60))
    except BaseException:
        _unlink_if_exists(tmp_path)
        raise
if not downloaded:
    raise RuntimeError(f"Failed to download '{remote_key}' after {retries} retries")
```

`_TRANSFER_CONFIG` is the module-level `TransferConfig()` with `preferred_transfer_client = "classic"` set by attribute
(above); it is reused across attempts, since it carries no per-attempt state.

`_unlink_if_exists` is a three-line module function (`os.unlink`, ignore `FileNotFoundError`), shared with
`_install_verified_tmp`. Import `TransferConfig` from `boto3.s3.transfer`.

**HTTP cold branch.** Replace the body of `_download_http_to_file` after the download (228-242) with
`_install_verified_tmp(meta["local_path"], local_cache_path, record, meta["size"], meta["md5sum"], "HTTP")`.
This adds the size check and routes cleanup through `_install_verified_tmp`'s own `except BaseException` (step
5 above), so a `KeyboardInterrupt` during `os.chmod`/`os.replace` cannot leak the temp file; the caller needs no
extra `try`/`except`. Add `prefix=".dm-tmp-"` to the `mkstemp` at 174 (in `_http_download_with_retry`, which
streams and hashes the download — see §2 R4), so every cache temp has one name pattern. [Verified] `record.size`
for an HTTP external is the byte count streamed at `add_external` time (185, 199, 1606).

**`fast`.** The cold-download check is always enforced: size always, md5 when the record has one. `fast` keeps
its meaning for already-cached files (529-531, `validate()`).

### R5: concurrency without locks

1. Delete the check at `datamanifest.py:547-550`. With R4, every cold install is temp, chmod, then `os.replace`.
   Racers each download to their own temp, verify, and replace. The last replace wins with identical bytes. A
   reader that opened the earlier inode keeps valid data.
2. `_update_local_checkout`: compare `os.path.realpath()` on both sides everywhere a link target is compared to
   `local_cache_path`. `local_cache_path` is only `abspath`ed (`_init_local_cache`, 884), never `realpath`ed, so
   the existing `exists()` branch's `Path(local_path).resolve().as_posix() != local_cache_path` compare (589)
   resolves symlink components of `local_path` but not of `local_cache_path`; if the cache prefix is itself
   reached through a symlinked directory, this raises a false `FileMismatchError` for a correctly-linked file,
   with no race involved (§2). Fix 589, the new pre-heal re-check below, and the creator path's readlink compare
   the same way, as a side effect of this item. `local_path` is dangling in the `else` branch (594-607)
   (`exists()` was `False` above, and a symlink to a missing target reports `exists() is False` while
   `islink() is True`). A dangling link is healed with one minimal private helper, `os.replace`d atomically into
   place, but only after a re-check confirms it is still dangling; a link that resolves to a different target is
   never unlinked — raise instead (whether that is observed in the `exists()` branch below or in the re-check):

   ```python
   if os.path.exists(local_path):
       resolved = os.path.realpath(local_path)
       if resolved != os.path.realpath(local_cache_path):
           raise FileMismatchError(f"{local_path} points to {resolved} instead of {local_cache_path}")
   else:
       os.makedirs(os.path.dirname(local_path), exist_ok=True)
       if os.path.islink(local_path):
           try:
               old_local_cache_path = os.readlink(local_path)
           except FileNotFoundError:             # a racer removed it
               old_local_cache_path = None
           if old_local_cache_path is not None and os.path.islink(old_local_cache_path):
               raise RuntimeError(...)            # existing nested-symlink message
           if os.path.exists(local_path):
               # a racer turned this into a resolving link since the exists() check above;
               # it is no longer dangling, so compare it exactly like the exists() branch above
               resolved = os.path.realpath(local_path)
               if resolved != os.path.realpath(local_cache_path):
                   raise FileMismatchError(f"{local_path} points to {resolved} instead of {local_cache_path}")
           else:
               _heal_dangling_symlink(local_path, local_cache_path)
       else:
           try:
               os.symlink(local_cache_path, local_path)
           except FileExistsError:
               try:
                   existing = os.readlink(local_path)
               except OSError:                    # EINVAL (not a symlink) or a racer's FileNotFoundError
                   raise FileMismatchError(f"{local_path} exists and is not a symlink to {local_cache_path}")
               if not os.path.isabs(existing):
                   existing = os.path.join(os.path.dirname(local_path), existing)
               if os.path.realpath(existing) != os.path.realpath(local_cache_path):
                   raise FileMismatchError(f"{local_path} points to {existing} instead of {local_cache_path}")
   ```

   `_heal_dangling_symlink(local_path, local_cache_path)` is the one new private helper, called only once the
   re-check above still finds the link dangling: create a temp symlink in the same directory as `local_path`,
   named `.dm-tmp-` + `uuid4().hex` (a fresh name per call, so cleanup can never remove another racer's temp —
   `random_string` reseeds after fork and is not used here), pointing at `local_cache_path`, then `os.replace`
   it onto `local_path`; on any exception, unlink that same temp symlink (ignore `FileNotFoundError`) and
   re-raise. `os.replace` on a symlink replaces the link itself, not its target, so this never touches
   `local_cache_path`.

   **What the re-check closes, and what it does not.** Once the re-check finds the link still dangling, the
   only thread that can still touch `local_path` before our `os.replace` is another healer — a creator
   (`os.symlink` in the `else` branch above) needs `os.path.islink(local_path)` to be `False`, which cannot be
   true once a dangling link exists. So after the re-check, a creator gets `FileExistsError` against the
   dangling link and falls into the compare-and-raise path above; only two healers can still race each other,
   and that is exactly the accepted residual (§9 item 2).

   **What the guarantee actually covers.** The supported deployment is many processes sharing one checkout and
   one cache prefix, so every racer heals toward the *same* target; for that case the link is always correct
   and no racer ever observes it missing. Two different targets racing to heal *one* checkout is an
   unsupported misconfiguration (two cache prefixes, or two manifest revisions, pointed at one checkout). The
   code detects this best-effort — a thread that observes the link already resolving to the other target,
   either in the `exists()` branch (587-593) or in the re-check above, raises `FileMismatchError` — but a
   microsecond window remains between a healer's re-check and its own `os.replace`, during which another
   healer's `os.replace` can land first and go undetected. No absolute "a valid link to a different target is
   never replaced" claim holds; it holds only for same-target racers.

   Same target: every racer succeeds — the atomic replace closes the window where a racer could delete a
   correct link after another racer's `sync()` already returned (a plain unlink-then-link leaves that window
   open). Different target, link resolving at the time a thread checks: that thread raises `FileMismatchError`
   (either in the `exists()` branch, 587-593, or the re-check above), and the link points to the other
   instance's target. Different target, two healers racing on the *same* dangling link within the microsecond
   window above: not asserted to raise (§9 item 2) — the last healer wins silently.
3. `sync()`: line 1006 becomes `target_keys = list(dict.fromkeys(keys))`. Unknown-key validation still runs first.
4. Docs: change `README.md:3` to "...fast checkouts, and data safety through size and md5 verification and atomic
   renames into a shared cache (no file locks)." Change "file lock lifecycle" in `docs/design-add-s3.md:804` to
   "file handle lifecycle". Add a README note: after a crash, `.dm-tmp-*` files in the cache (downloads) and in
   the checkout tree (symlink heals) are safe to delete when no sync is running.

### R6: exports

`__init__.py` imports `DataManifest`, `DataManifestWriter` and the 8 exception classes from §2, and lists all 10
in `__all__`. `from datamanifest.datamanifest import X` keeps working.

### R7: version, CHANGELOG, housekeeping

- `pyproject.toml:7` → `version = "2.0.0"`. No recipe change (§2).
- New `CHANGELOG.md` (§5 text). Releases before 2.0.0 are not recorded; point at the git tags.
- README: constructor keywords, `batch()`, the cold-download check, the lock claim (R5), top-level exception
  imports. `CLAUDE.md`: same class notes, plus the test-count line after the run.
- **Housekeeping (user-approved), maps to no R1-R7 requirement:** add `COORDINATION.*` and `STATUS.*` to
  `.gitignore`. Run `git rm --cached COORDINATION.http-external.md`; the file stays on disk.

## 4. Public API change table

| API | 1.3.0 / HEAD | 2.0.0 | Compatibility |
|---|---|---|---|
| `DataManifest.__init__` | `(manifest_fname)` | `+ *, checkout_prefix=None, local_cache_prefix=None` | Additive. Exactly one → `ValueError`. |
| `DataManifestWriter.__init__` | forwards `*args, **kwargs` | same, accepts the new keywords | Additive. Still needs a writable manifest. |
| `DataManifestWriter.batch()` | — | new context manager | Additive. |
| `add_external` | `(key, uri=None, notes="", **kwargs)` | `(key, uri=None, notes="", *, s3_uri=None)` | **Breaking**: unknown keyword → `TypeError`. |
| `sync` | v1.3.0: `(fast=False, progress_bar=False, skip_remote_check=False, max_workers=8)` | `(*, keys=None, fast=..., ...)` | **Breaking**: positional → `TypeError`. |
| Cold S3 download | no check | size always, md5 if recorded, regardless of `fast` | **Breaking**: new `FileMismatchError`. |
| Cold HTTP download | md5 if recorded | + size | **Breaking**: new `FileMismatchError`. |
| Cold S3 download, CRT opt-out | n/a (picks CRT client when eligible) | `TransferConfig` attribute forces the classic client | Additive. Inert on boto3 without CRT support. |
| `sync(keys=)` duplicates | each synced | deduped, first-seen order | Fix. |
| Cold-fetch race | `RuntimeError("... already exists")` | removed | Fix. |
| Symlink create race | `FileExistsError` | same target: success. different target, link resolving: `FileMismatchError` | Fix. |
| Dangling-symlink heal | unlink + `os.symlink`, racer gets `FileExistsError` | re-check + atomic temp-symlink + `os.replace`; different-target heal raises `FileMismatchError` when the other target is observed, otherwise last-writer-wins in a microsecond window (§9 item 2) | Fix. |
| Package exports | 1.3.0: 2 names, HEAD: 3 names | 10 names | Additive. |

## 5. CHANGELOG text

```markdown
# Changelog

## [2.0.0] - YYYY-MM-DD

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
  multipart chunk size), to get ordered writes without seeking.
- Downloaded cache files and healed checkout symlinks are installed from a `.dm-tmp-*` temp file created next
  to the final path. A crash can leave one behind in the cache or checkout tree; it is safe to delete when no
  sync is running.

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
```

**v1.3.0..HEAD API diff** — [Verified] from `git diff v1.3.0 HEAD -- src/datamanifest/`:

- `sync`: `(self, fast=False, ...)` → `(self, *, keys=None, fast=False, ...)` (breaking).
- New: `UnknownKeyError` (exported), `sync_prefix`, `sync_glob`, `find_prefix`, `sync(keys=)` with up-front
  unknown-key validation and `keys=[]` as a no-op.
- `main.py`: `sync_main(..., prefix=None, glob_pattern=None)`. `dm sync` gains mutually exclusive `--prefix` and
  `--glob`.
- `sync` failure message: `"Failed to sync {n} record(s)"` → `"Failed to sync {n} of {m} record(s)"`. The aggregate
  `RuntimeError` already existed in 1.3.0.
- `glob` and `glob_records` existed in 1.3.0 (unchanged context in the diff).

## 6. Implementation phases

Each phase adds its tests, then the change, then runs `pytest --verbose tests/` green. P5 runs first.

| Phase | Content |
|---|---|
| P5 | Test S3 hygiene: `tests/s3_helpers.py`, `tests/conftest.py`, run prefix, session purge and leak check, migrate all S3 writers (§7.1). No source change. |
| P1 | R6 exports, R3 signature, `sync` dedupe, plus housekeeping (user-approved, no requirement): `.gitignore`, `git rm --cached COORDINATION.http-external.md`. |
| P2 | R1 constructor keywords and message hint. |
| P3 | R4 + R5 together (both rewrite the S3 cold branch): `_HashingWriter`, `_install_verified_tmp`, HTTP path, delete 547-550, symlink branch. |
| P4 | R2 `batch()`, plus the `_add_or_update` and `add_external` upload-failure rollbacks — these land with or before `batch()`, since its `finally`-save is unconditional only given the rollback. |
| P6 | Version 2.0.0, `CHANGELOG.md`, README, `CLAUDE.md`, lock-claim edits. `CLAUDE.md`'s "Running Tests" section gains the `PYTHONPATH=src pytest tests/` worktree instruction (§7). |

Tagging, pushing and publishing are user steps after merge. `make tag` also pushes the tag (`Makefile:66-67`).

## 7. Test plan

In a worktree, run tests as `PYTHONPATH=src pytest tests/`, not bare `pytest tests/`: the installed `datamanifest`
package is an editable install pointing at the main checkout (`pip show datamanifest` → `Editable project
location: /home/nathanboley/src/datamanifest`), so a worktree's own `src/` is not on the import path unless
`PYTHONPATH` says so, and tests silently run against the main checkout's code instead of the worktree's.

### 7.1 S3 hygiene (`tests/s3_helpers.py` + `tests/conftest.py`)

- [Verified] New plain module `tests/s3_helpers.py` (not `conftest.py`, so every test imports it the normal way —
  `from s3_helpers import ...` — instead of `from conftest import ...`, which pytest discourages and which can
  resolve to two separate module objects, and hence two separate flag variables, under
  `--import-mode=importlib`). It holds `S3_TEST_BUCKET`, `S3_TEST_BASE_PATH`, `GIT_HASH` (from the module-level
  `_find_current_git_hash()`), `RUN_PREFIX = f"{S3_TEST_BASE_PATH}/{GIT_HASH}-{uuid.uuid4().hex}/"` (trailing
  slash), `run_s3_uri(tag)` (returns `s3://{S3_TEST_BUCKET}/{RUN_PREFIX}{tag}-{random_string(16)}`),
  `_purge_versions(bucket_name, prefix)`, `purge_s3_prefix(uri)`, `purge_prefix(prefix)`, `list_remaining(prefix)`,
  and `mark_s3_touched()` / `s3_was_touched()` (a module-level flag, set and read through functions rather than
  imported directly, so every caller shares one flag regardless of import path). `test_datamanifest.py` imports
  `RUN_PREFIX`, `S3_TEST_BUCKET`, `_purge_versions`, `mark_s3_touched`, `purge_s3_prefix` and `run_s3_uri` from
  `s3_helpers`, and keeps its own `purge_s3_key(bucket_name, key)` as a one-line wrapper around `_purge_versions`.
  `test_parallel_sync.py` imports `S3_TEST_BUCKET`, `mark_s3_touched`, `purge_s3_prefix` and `run_s3_uri` from
  `s3_helpers` (not from `test_datamanifest`). `test_datamanifest.py` still defines its own `_find_current_git_branch`
  and module-level `GIT_BRANCH`; those are used only by that file and were not moved.
- `purge_prefix(prefix)`: raise `ValueError` unless `prefix.startswith(RUN_PREFIX)`. Paginate `list_object_versions`
  and send `delete_objects` for every `Versions` and `DeleteMarkers` entry (≤ 1000 per call); raise `RuntimeError`
  if a response has `Errors`. It also pages `list_multipart_uploads` and aborts each one it can see, through the
  shared `_list_multipart_uploads(client, prefix)` helper — but the test IAM identity lacks
  `s3:ListBucketMultipartUploads`/`s3:AbortMultipartUpload` (§1, user-approved gap), so that call raises
  `AccessDenied`, which the helper catches, warns once per run (`_multipart_access_denied_warned`, a module-level
  flag shared with `list_remaining`), and yields nothing. In practice `purge_prefix` and the post-purge check
  (below) cover only object versions and delete markers; incomplete multipart uploads under the run prefix are
  invisible to both and are not cleaned up by this suite (see §9).
- `list_remaining(prefix)`, used by `conftest.py` for the post-purge re-list: pages `list_object_versions` for
  remaining `Versions`/`DeleteMarkers`, plus `_list_multipart_uploads` for uploads (subject to the same
  `AccessDenied` gap as `purge_prefix`), and returns them as a flat list of `(kind, key, version_or_upload_id)`
  tuples.
- Every bucket other than `S3_TEST_BUCKET`, and every prefix not under `RUN_PREFIX`, is refused by all four purge
  helpers: `_purge_versions` (bucket and prefix), `purge_s3_prefix` (delegates to `_purge_versions`), `purge_prefix`
  and `purge_s3_key` (delegates to `_purge_versions`).
- The "touched S3" flag is set by `check_s3_bucket_versioning` (`test_datamanifest.py`, after the versioning check
  passes) and `check_s3` (`test_parallel_sync.py`, same) by calling `mark_s3_touched()` — not by `run_s3_uri` —
  and only once the bucket-accessibility/versioning check has already succeeded, so a run with no S3 credentials
  skips the check, never marks itself touched, and `pytest_sessionfinish` skips the purge cleanly. This also
  closes the gap where a test that builds its key directly from `RUN_PREFIX` (the migrated external-key tests)
  never calls `run_s3_uri` and so would never set the flag on its own: any test reaching either fixture is
  "touched", regardless of which helper it then calls. **Rule:** every test that writes to S3 — today's and
  every test this plan adds in §7.2 and §7.3 — must depend (directly or transitively, through a fixture such as
  `manifest_fname` or `parallel_manifest`) on `check_s3_bucket_versioning` or `check_s3`. No S3-writing test may
  skip both.
- `tests/conftest.py` holds only `pytest_sessionfinish`: if `s3_was_touched()`, run `purge_prefix(RUN_PREFIX)`,
  call `list_remaining(RUN_PREFIX)`, and if anything remains, print each entry and set `session.exitstatus = 1`.
- Migrated every S3 writer to `run_s3_uri`/`RUN_PREFIX`: datastore URIs and hard-coded external keys in
  `test_datamanifest.py`, and the two remote-URI call sites in `test_parallel_sync.py`.
  `test_conflict_detection.py` and `test_prefix_sync.py` touch no S3. They do not import boto3, use fake buckets
  (`s3://test-bucket/...`), and `test_prefix_sync.py` patches `sync_record`.
- The existing per-test purges (`s3_cleanup`, `purge_s3_key`, the `manifest_fname` teardown) stay.

### 7.2 Concurrency (3 tests)

- **(a) Multi-process cold fetch.** The parent uploads one 9 MiB object through `DataManifestWriter.add` under the
  run prefix. Then 6 workers from `multiprocessing.get_context("spawn")` wait on a `Barrier`. Each opens
  `DataManifest(path, checkout_prefix=shared_co, local_cache_prefix=shared_cache)` (a fresh cache, not the
  writer's) and runs `sync(keys=[k])`. Assert: every exit code is 0, the cache file md5 equals the record, the
  symlink resolves to `get_local_cache_path(k)`, and no `.dm-tmp-*` remains in either the cache or the checkout
  directory. Workers take only picklable arguments.
- **(b) Symlink thread race, no S3.** Write a manifest by hand (as in `test_prefix_sync.py`). Create one cache
  file per instance under test (one for the single-instance cases, one per instance for the two-instance cases
  below) and open with R1 keywords. 16 threads behind a `Barrier` call
  `_update_local_checkout(k)`. Every case also asserts no `.dm-tmp-*` remains in the checkout directory:
  - same target, no existing link: no exception, link correct, no `.dm-tmp-*` left.
  - two instances with different `local_cache_prefix`, each with its own cache file, same checkout, no existing
    link (so each thread takes the `os.symlink`/`FileExistsError` path): every thread of exactly one instance
    raises `FileMismatchError`, and the link points to the other instance's target.
  - a pre-created dangling link, same target: no exception, link healed via `_heal_dangling_symlink`.
  - a pre-created dangling link, two instances racing to heal it to *different* targets (each with its own
    cache file): assert only what is deterministic — the final link points to one of the two targets, no
    `.dm-tmp-*` remains, and every exception any thread raises is `FileMismatchError` (§9 item 2). Do not assert
    that a loser always raises; the re-check (§3 R5 item 2) can let both threads succeed with no error.
  - cache prefix reached through a symlinked directory: the real cache directory lives outside the
    symlinked prefix, and `local_cache_prefix` is the symlink. On a hand-written manifest (no S3), two direct,
    sequential calls to `_update_local_checkout(k)` both succeed (the second is the same-target `exists()`-branch
    compare). Separately, two threads behind a `Barrier` both call `_update_local_checkout(k)` with no existing
    link (same-target creator race): both succeed, and the link resolves to the real cache file.
- **(c) Dedupe spy.** `patch.object(dm, "sync_record")`. Then `sync(keys=[k, k, k])` calls it once.

### 7.3 Functional

- **R1:** copy a manifest into a dir, then `chmod 0555` the dir and `0444` the file. Open with both keywords and
  `sync()`. Assert the dir listing is unchanged (record `os.geteuid()`, because root bypasses permissions).
  Restore the dir to its original mode in a `finally`, before the test returns — the `cleandir` fixture's
  `shutil.rmtree` teardown (`test_datamanifest.py:121`) needs write permission on the directory it removes.
  Exactly one keyword → `ValueError`. Neither keyword and no config → `MissingLocalConfigError` with the new hint.
- **R2:** spy on `_save_to_disk_unlocked`. 20 `add_external` calls in `batch()` → 1 save. An exception raised
  inside `batch()`, after at least one mutation already ran, → 1 save, and the exception propagates (an
  exception raised before any mutation marks the batch dirty triggers no save; the test must mutate first).
  Inside `batch()`, one good `add`, then an `add` whose `_upload_to_s3` raises (monkeypatched): the exception
  propagates, and reopening the manifest the `finally`-save wrote succeeds and does not contain the failed key.
  The same, but with `update(k)` on an existing key: the exception propagates, and the reopened manifest keeps
  the prior `s3_version_id` and `md5sum` for `k`; the old checkout link still resolves, because the unlink at
  1512 runs after the upload and never ran. Every upload in that test fails, so the test itself calls
  `writer._save_to_disk()` once, inside `batch()`, before the failing `update(k)`, to mark the batch dirty —
  otherwise the exception raised before any mutation would leave nothing to save. Added in review: a test that
  the final save's own failure escapes `batch()` with the original exception attached as its `__context__`; a
  test that a block raising before any mutation triggers no save; a test that `_batch_dirty` survives a failed
  final save, so a later save attempt still writes the deferred mutation.
- **R3:** `add_external(k, uri, nots="x")` → `TypeError`. The `s3_uri=` test (`test_datamanifest.py:2664-2673`)
  still passes.
- **R4:** monkeypatch `_HashingWriter.write` so it flips one byte in `data` before calling the original
  `write` — this simulates wire corruption, where both the hash and the file see the corrupted byte, since a
  real `_HashingWriter` always hashes exactly what it writes. A variant that corrupts only the file write (not
  the hash) is not testable without a second read, which R4 forbids, and is not specified. Expect
  `FileMismatchError`, no final file, no `.dm-tmp-*`. The md5-less multipart case (`tests/test_cold_download.py`)
  is an external object uploaded with `boto3`'s `upload_file` against a real 9 MiB body — `add()` itself uploads
  a 9 MiB body single-part, so the multipart (md5-less) record needs its own upload path — and asserts `"-" in
  s3_hash`. Set its `size` to actual+1 (an underrun, so it is not caught by the overrun-retry path) →
  `FileMismatchError`. The same with `fast=True` still raises. HTTP size mismatch with the existing HTTP mocks
  (`test_datamanifest.py:2224+`). Two more, for the overrun retry, both stubbing `boto3.s3.inject.object_download_fileobj`
  (this works because `boto3.resource("s3")` is created per download — see §9 for the consequence if that ever
  changes to a cached resource): (i) write `record.size + k` bytes on attempt 1 and `record.size` bytes on
  attempt 2 → success, correct file content, no `.dm-tmp-*` left behind; (ii) raise `ResponseStreamingError` on
  attempt 1, with `time.sleep` patched, then succeed on attempt 2 → success, no `.dm-tmp-*` left behind. (ii) is
  not a duplicate of (i): it is the only test that exercises the unlink inside the `ResponseStreamingError`
  handler, which (i) never reaches. `tests/test_cold_download.py` has its own session-scoped `check_s3` fixture
  that calls `mark_s3_touched()`, independent of `test_datamanifest.py`'s `check_s3_bucket_versioning`.

  `test_sync_http_external_md5_mismatch` (`test_datamanifest.py`) uses 16-byte original content and 18-byte
  changed content, and asserts `match="Size mismatch"`: `_install_verified_tmp` checks size before md5, so this
  mismatch is caught as a size mismatch first. A second test,
  `test_sync_http_external_md5_mismatch_equal_length`, uses equal-length original and changed content (e.g.
  `b"original content"` → `b"ORIGINAL content"`) so the size check passes and the md5 check raises
  `FileMismatchError` matching `"MD5 mismatch"`, with no `.dm-tmp-*` left in the cache dir.
- **R6:** for every `BaseException` subclass defined in `datamanifest.datamanifest` whose name has no leading `_`,
  assert it is in `datamanifest.__all__` and `getattr(datamanifest, name) is cls`.
- **R7:** the first `## [x.y.z]` heading in `CHANGELOG.md` equals the `pyproject.toml` version. The regex
  matches only a numeric `x.y.z` heading, so a leading `## [2.0.0] - Unreleased` heading still matches on the
  bracketed version, ignoring the trailing date/status text.

### 7.4 Benchmark (manual, informational, no gate)

`scripts/benchmark_cold_download.py` compares the v1.3.0 path (`download_file`) with the 2.0.0 path
(`download_fileobj` into `_HashingWriter`, temp file, verify, `os.replace`), with and without md5 hashing. It is
read-only against S3 and writes only to `--dest`.

Measured 2026-12-28 on an idle AWS Batch m5 instance (16 vCPU, 61 GiB), writing to EFS at `/efs/analytics`,
boto3 1.43.7 / s3transfer 0.17.0, no awscrt. Objects, both in `s3://karius-biomarker-data-assets`:
`annotation/gencode/gencode.v39.basic.annotation.protein_coding.gff3` (776 MiB, 98-part ETag) and
`annotation/JASPAR2024_hg38.bb` (60 GiB, 7699-part ETag).

| Path | 776 MiB, median of 3 | peak RSS | 8 concurrent (6.2 GiB) | peak RSS | 60 GiB, 1 run | peak RSS |
|---|---|---|---|---|---|---|
| v1.3.0 `download_file` | 6.5 s (119 MiB/s) | 80 MiB | 56.6 s (110 MiB/s) | 276 MiB | 393 s (157 MiB/s) | 141 MiB |
| 2.0.0, no md5 (`md5sum` empty) | 6.1 s | 143 MiB | — | — | — | — |
| 2.0.0 + md5 | 6.7 s | 152 MiB | 58.1 s (107 MiB/s) | 784 MiB | 403 s (153 MiB/s) | 187 MiB |

Throughput: no regression. The md5 pass costs ≈3% (0.2 s per 776 MiB, 10 s per 60 GiB), inside run-to-run
noise. A link faster than MD5 would show more.

Memory scales with concurrency, not with object size: buffering is bounded by `max_in_memory_download_chunks`
(10) × `multipart_chunksize` (8 MiB) per download, so the 60 GiB object peaks at 187 MiB — 46 MiB above the
v1.3.0 path — while 8 concurrent 776 MiB downloads need 784 MiB against 276 MiB. `sync(max_workers=8)`
therefore wants roughly 800 MiB resident. Deployments with a per-shard memory cap near 1 GiB should lower
`max_workers` or set `config.max_in_memory_download_chunks` on a `TransferConfig` before upgrading.

The 776 MiB object produced the same md5 on every run across both s3transfer versions (0.17.0 and 0.19.3),
single and 8-way, which is evidence that the non-seekable in-order write path is not specific to the
s3transfer version §2 was verified against.

An earlier run on the shared analytics host (load average 36, boto3 1.44.18 / s3transfer 0.19.3) gave the same
picture with noisier wall times: 8.6 s / 8.4 s / 8.9 s single, and 309 MiB against 829 MiB peak RSS at 8-way.

## 8. Scope cuts and follow-ups

Cut from 2.0.0:

1. md5 backfill without a re-read, and always-hash. `DataManifestWriter.sync_record` (1174-1188) is unchanged:
   it still re-reads the downloaded file to compute the backfill md5, even though the download already hashed
   it (R4). See §9 item 8.
2. `_detect_conflicts` (1412-1455) flags two writers that backfill the same md5 as a conflict (1438-1441).
   Follow-up.
3. Atomic installs for writer-side paths: `_copy_local_file_to_local_cache` (`shutil.copyfile`, 1476) and the
   `add_external` HTTP branch (`shutil.move` from system tmp, 1598-1621). Follow-up.
4. Directory permissions under umask (`makedirs(mode=...)` is masked; `_init_checkout_prefix` passes no mode, 901).
   Follow-up. See §9 item 9 for the practical consequence of the existing `0o2770` default under umask 022.
5. Basename suffix and length constant on temp names.
6. Heavy test infra: boto3 write-recording hook, xdist handling, test-name sanitizer, purge self-test, moving each
   `upload_file` inside its `try`.
7. HEAD-only seam tests and high iteration counts.
8. Benchmark acceptance gate.
9. No extra mitigation for partial visibility of S3 downloads at the final cache path: every cold install (R4,
   R5) writes to a temp file first and installs via `os.replace`/rename, so the final path is never partially
   written (§2 R4).
10. `boto3.resource("s3")` runs per call from worker threads against the shared default session; boto3
    documents sessions and resources as not thread-safe. Pre-existing (`datamanifest.py:541`), out of scope for
    this round [Unverified for the installed botocore]. The §7.3 R4 overrun and `ResponseStreamingError`-retry
    tests patch `boto3.s3.inject.object_download_fileobj`, which works only because the resource is created
    per download rather than cached; caching the resource in a future change would silently disable those stubs
    (they would patch a method the cached resource's bound object no longer looks up through).
11. Other follow-ups noticed: `recipe/recipe.yaml:22,27` pins `python >=3.6` against
    `requires-python = ">=3.7"`; the outer `ResponseStreamingError` branch never fires, because s3transfer
    retries streaming errors itself and then raises `RetriesExceededError` (`download.py:878`), and on its last
    attempt it would still sleep 10-60 s before raising.
12. After a CONFLICT `RuntimeError` from `_save_to_disk_unlocked`, `_last_known_content` is not updated, so the
    next save from the same writer can report the same conflict again. Behavior predates 2.0.0.
13. The §7.4 benchmark covers 776 MiB and 60 GiB objects on an idle Batch instance. It does not cover a cold
    `sync()` through the manifest itself (manifest parse, checkout symlinks, md5 backfill), only the download
    path that changed.

## 9. Residual risks

1. **Small-object retry duplicates bytes.** [Verified] Below 8 MiB, s3transfer writes
   inline. On a retryable error it restarts the GET from offset 0 (`download.py:806-877`) and writes again
   (923-933), bypassing the `DeferQueue`. With a non-seekable sink, the start of the file is written twice. The
   outer retry loop now retries with no sleep when `bytes_written > record.size`, on every attempt but the
   last; the last attempt falls through to `_install_verified_tmp`, which raises `FileMismatchError` for a
   genuine overrun instead of retrying forever. A genuine underrun or md5 mismatch is never retried — it raises
   immediately on the attempt that produced it.
2. **Dangling-link healing with two different targets** can end with either target and no error, but only
   inside the microsecond window between a healer's re-check and its `os.replace` (§3 R5 item 2); outside that
   window the racer observes the other target and raises `FileMismatchError`. This is a deliberate trade: it
   needs a misconfiguration (two different cache prefixes, or two manifest revisions, sharing one checkout),
   and no lock-free design closes the window without a lock.
3. **Memory.** [Verified] The non-seekable path tags GETs `IN_MEMORY_DOWNLOAD_TAG` (`download.py:226-227`), bounded
   by `max_in_memory_download_chunks=10` × `multipart_chunksize` 8 MiB (`manager.py:57, 67, 273-275`).
   [Inferred] Up to about 80 MiB per cold download, so about 640 MiB at `max_workers=8`. [Verified] Measured
   784 MiB peak RSS for 8 concurrent cold downloads, against 276 MiB on v1.3.0, and 187 MiB for a single
   60 GiB object, against 141 MiB (§7.4) — the ceiling is per download, not per byte. Cap `max_workers` or
   `max_in_memory_download_chunks` where a shard's memory limit is near 1 GiB.
4. **MD5 CPU.** Hashing runs on the single IO thread (ranged path) or the request thread (small path). It can cap
   throughput on fast EFS. [Verified] At 120-157 MiB/s it costs about 3% (§7.4); a link fast enough to outrun
   MD5 would show more.
5. **Orphaned `.dm-tmp-*`** after a crash, as large as the object. Not swept automatically.
6. **NFS.** A stale attribute cache can cause a duplicate download (accepted). Replacing a file that another
   client holds open can leave `.nfsXXXX` files.
7. **`batch()`** widens the window for a concurrent-writer conflict. Detection still runs at the single save.
   This is sound only because `_add_or_update` and `add_external` roll back `_data[key]` on a failed upload,
   catching `BaseException` so even a `KeyboardInterrupt` rolls back; without that, a failed mutator inside
   `batch()` could leave a half-built record for the deferred save to persist.
8. **`DataManifestWriter.sync_record`'s md5 backfill still re-reads the file** (approved cut, §8 item 1) even
   though the cold download that just populated the cache already computed a hash for records with an md5sum.
   It does not for md5-less externals, which is what triggers the backfill, so there is no hash to reuse in the
   case that matters.
9. **Cache directories are `0750` under a typical `umask 022`**, because `DEFAULT_FOLDER_PERMISSIONS = 0o2770`
   (`config.py:1`) is masked (approved cut, §8 item 4). Another user therefore cannot create a `.dm-tmp-*` temp
   file in a cache directory it does not own, so the lock-free design still needs every writer to share a
   group, same as today.
10. **Production bucket.** A killed test run (SIGKILL, CI timeout) runs no session hook and leaves objects under
    `RUN_PREFIX`. Cleanup is a manual, user-approved step.
11. **Rollback after a successful upload.** If `_upload_to_s3` succeeds but a later step in 1503-1514 (or
    `add_external`'s HTTP move/checkout step) raises, the rollback restores `_data` but does not delete the S3
    object already uploaded, or a cache file `_copy_local_file_to_local_cache`/`shutil.move` already wrote.
    Both are harmless: no record in the manifest references the orphaned version ID, and a later retry uploads
    a fresh version under the same key. For an `update`, if the old checkout symlink has already been unlinked
    (1638) when `_update_local_checkout` (1640) then raises, the rollback restores the prior record in `_data`,
    but the old link stays gone — the manifest and the checkout tree briefly disagree. The next `sync()` of the
    key recreates the link from the restored record.
12. **Incomplete multipart uploads are invisible to the purge and the leak check** (user-approved gap, §1, §7.1).
    The test IAM identity lacks `s3:ListBucketMultipartUploads`/`s3:AbortMultipartUpload`, so a run killed mid
    multipart-upload (SIGKILL, CI timeout) can leave billed incomplete parts under `RUN_PREFIX` that neither
    `purge_prefix` nor the post-purge `list_remaining` check can see or report; only a one-line `AccessDenied`
    warning is printed, once per run. s3transfer aborts a failed upload itself on a clean exception path, so this
    matters only for an unclean kill, not for an ordinary test failure.

## 10. Self-grade

**A-.**

- Every file:line claim in §2-§3 and §7.1 was read in this session, against `datamanifest.py`, the tests, and
  the installed boto3 1.44.18 / s3transfer 0.19.3. The `TransferConfig.preferred_transfer_client` attribute
  idiom cites the installed boto3 source directly (`inject.py:471-472`, `transfer.py:374-380`); no third-party
  version-history claim remains in the doc.
- Scope check: every change maps to one requirement or to an earlier review finding (see Review history below). Beyond the requirements themselves, the design adds: `prefix=".dm-tmp-"` on the
  HTTP `mkstemp`; `FileNotFoundError` tolerance on `readlink`; `_heal_dangling_symlink` and its pre-heal
  re-check; the `_add_or_update` and `add_external` rollbacks on upload failure; the overrun-retry branch in
  the S3 cold loop; the `os.path.realpath()` comparison fix for a symlinked cache prefix. No new knobs, env
  vars or public helpers.
- The 1.3.0 `sync` already aggregated failures before this design (only the message changes). The small-object
  path is not retry-safe for a non-seekable sink; the overrun retry mitigates it (§9 item 1). The dangling-link
  heal uses an atomic temp-symlink helper, with a re-check immediately before it fires. The CRT opt-out needs no
  boto3 version floor. Both link-target comparisons (the `exists()` branch and the creator path) now resolve
  symlinks on both sides, so a symlinked cache prefix no longer produces a false `FileMismatchError` for a
  same-target racer.
- Why not A: §7.4 measures the download path in isolation, not a cold `sync()` end to end. No code or test was
  run while writing this doc.

## Review history

Design reviews (each verified claims against the source and the installed boto3/s3transfer):

- **Round 1 — B+, 18 findings.** `batch()` finally-save persisting a half-built record after a failed upload
  (led to the mutator rollbacks); dangling-link heal race; overrun-retry specification; the boto3 pin replaced
  by the `preferred_transfer_client` attribute idiom; test leak-check gating.
- **Round 2 — B+, 16 findings.** Heal re-check before replacing a link; rollback scope (upload/cache/checkout
  only, never the save) and `except BaseException`; the existing HTTP md5-mismatch test's expected message;
  CHANGELOG accuracy.
- **Round 3 — B+, A- once three conditions applied, 11 findings.** Corruption test must flip bytes before the
  hash (no second read); HTTP rollback must not delete a shared cache file; `realpath` on both sides of every
  link comparison (also fixes a pre-existing false `FileMismatchError` with a symlinked cache prefix). The EM
  verified the three conditions in the doc.

Implementation reviews (A- each): cycle A (P5, P1, P2) — purge guards, writer-keyword test, fp close on init
failure; cycle B (P3) — equal-length HTTP md5 test, barrier timeout, `cfg` renamed `_TRANSFER_CONFIG`; cycle C
(P4, P6) — README conflict wording, CHANGELOG parse, batch dirty-flag rule. A final test audit strengthened two
assertions and added tests for file mode, CONFLICT-not-rolled-back, ranged-path corruption, the removed
"already exists" error, and rollback keeping the shared cache file.

