"""Cold-download integrity (R4) and lock-free concurrency (R5) tests.

The S3 tests write under the run prefix (s3_helpers.RUN_PREFIX) and depend on
`check_s3`, which calls mark_s3_touched(). The symlink race tests use no S3.
"""

import dataclasses
import glob
import hashlib
import multiprocessing
import os
import shutil
import stat
import tempfile
import threading
from unittest.mock import patch

import boto3
import boto3.s3.inject
import botocore
import pytest

from datamanifest.datamanifest import (
    DataManifest,
    DataManifestWriter,
    DEFAULT_FILE_PERMISSIONS,
    FileMismatchError,
    _HashingWriter,
    _check_s3_versioning_enabled,
)

from s3_helpers import S3_TEST_BUCKET, mark_s3_touched, purge_s3_prefix, run_s3_uri

BIG_SIZE = 9 * 1024 * 1024  # above the 8 MiB multipart threshold
SMALL_CONTENT = b"small cold download payload\n"


@pytest.fixture(scope="session")
def check_s3():
    _check_s3_versioning_enabled(S3_TEST_BUCKET)
    mark_s3_touched()


@pytest.fixture(scope="module")
def s3_manifest(check_s3):
    """A manifest with a 9 MiB added file (md5 recorded), a small added file,
    and a 9 MiB multipart external (no md5). Yields (manifest_path, big_content)."""
    tmp = tempfile.mkdtemp()
    datastore = run_s3_uri("datastore")
    external = run_s3_uri("external")
    try:
        big = os.urandom(BIG_SIZE)
        big_path = os.path.join(tmp, "big.bin")
        with open(big_path, "wb") as fp:
            fp.write(big)
        small_path = os.path.join(tmp, "small.txt")
        with open(small_path, "wb") as fp:
            fp.write(SMALL_CONTENT)
        bucket, ext_key = external[len("s3://"):].split("/", 1)
        boto3.client("s3").upload_file(big_path, bucket, ext_key)

        manifest_path = os.path.join(tmp, "cold.data_manifest.tsv")
        with DataManifestWriter.new(
            manifest_path, datastore,
            checkout_prefix=os.path.join(tmp, "w_checkout"),
            local_cache_prefix=os.path.join(tmp, "w_cache"),
        ) as dm:
            dm.add("big.bin", big_path)
            dm.add("small.txt", small_path)
            dm.add_external("ext/big.bin", external)
        yield manifest_path, big
    finally:
        purge_s3_prefix(datastore)
        purge_s3_prefix(external)
        shutil.rmtree(tmp)


@pytest.fixture()
def fresh(s3_manifest, tmp_path):
    """Open the S3 manifest with an empty cache and checkout."""
    manifest_path, _ = s3_manifest
    co, cache = str(tmp_path / "co"), str(tmp_path / "cache")
    os.makedirs(co)
    os.makedirs(cache)
    dm = DataManifest(manifest_path, checkout_prefix=co, local_cache_prefix=cache)
    yield dm
    dm.close()


def _tmp_files(root):
    return glob.glob(os.path.join(root, "**", ".dm-tmp-*"), recursive=True)


def _md5(path):
    with open(path, "rb") as fp:
        return hashlib.md5(fp.read()).hexdigest()


def _assert_cold_failed(dm, key):
    assert not os.path.exists(dm.get_local_cache_path(key))
    assert _tmp_files(dm.local_cache_prefix) == []


# --- R4 ---------------------------------------------------------------------

def test_cold_s3_large_download_ranged_and_in_order(fresh):
    record = fresh.get("big.bin", validate=False)
    assert record.md5sum
    ranges = []

    def count_get(params, **kwargs):
        if "Range" in params:
            ranges.append(params["Range"])

    session = boto3._get_default_session()
    session.events.register("before-parameter-build.s3.GetObject", count_get)
    try:
        fresh.sync(keys=["big.bin"])
    finally:
        session.events.unregister("before-parameter-build.s3.GetObject", count_get)
    assert len(ranges) >= 2, ranges
    cache_path = fresh.get_local_cache_path("big.bin")
    assert _md5(cache_path) == record.md5sum
    assert _tmp_files(fresh.local_cache_prefix) == []
    assert stat.S_IMODE(os.stat(cache_path).st_mode) == DEFAULT_FILE_PERMISSIONS


def test_cold_s3_corruption_raises(fresh):
    original = _HashingWriter.write

    def corrupt(self, data):
        if self.bytes_written == 0:
            data = bytes([data[0] ^ 0xFF]) + bytes(data[1:])
        return original(self, data)

    with patch.object(_HashingWriter, "write", corrupt):
        with pytest.raises(FileMismatchError, match="MD5 mismatch"):
            fresh.sync_record("small.txt")
    _assert_cold_failed(fresh, "small.txt")


def test_cold_s3_large_download_corruption_raises(fresh):
    """Corruption on the ranged (>8 MiB) path: flipping one byte before the write raises
    FileMismatchError, with no final file and no .dm-tmp-* left behind."""
    original = _HashingWriter.write

    def corrupt(self, data):
        if self.bytes_written == 0:
            data = bytes([data[0] ^ 0xFF]) + bytes(data[1:])
        return original(self, data)

    with patch.object(_HashingWriter, "write", corrupt):
        with pytest.raises(FileMismatchError, match="MD5 mismatch"):
            fresh.sync_record("big.bin")
    _assert_cold_failed(fresh, "big.bin")


@pytest.mark.parametrize("fast", [False, True])
def test_cold_s3_multipart_external_size_mismatch(fresh, fast):
    key = "ext/big.bin"
    record = fresh.get(key, validate=False)
    assert record.md5sum == "" and "-" in record.s3_hash and record.size == BIG_SIZE
    fresh._data[key] = dataclasses.replace(record, size=record.size + 1)
    with pytest.raises(FileMismatchError, match="Size mismatch"):
        fresh.sync_record(key, fast=fast)
    _assert_cold_failed(fresh, key)


def test_cold_s3_multipart_external_size_only(fresh):
    fresh.sync(keys=["ext/big.bin"])
    path = fresh.get_local_cache_path("ext/big.bin")
    assert os.path.getsize(path) == BIG_SIZE
    assert _tmp_files(fresh.local_cache_prefix) == []


def test_cold_s3_overrun_retried(fresh):
    calls = []

    def fake(self, Fileobj, ExtraArgs=None, Callback=None, Config=None):
        calls.append(1)
        Fileobj.write(SMALL_CONTENT + (b"X" * 5 if len(calls) == 1 else b""))

    with patch.object(boto3.s3.inject, "object_download_fileobj", fake), \
            patch("datamanifest.datamanifest.time.sleep") as mock_sleep:
        fresh.sync_record("small.txt")
    mock_sleep.assert_not_called()
    assert len(calls) == 2
    with open(fresh.get_local_cache_path("small.txt"), "rb") as fp:
        assert fp.read() == SMALL_CONTENT
    assert _tmp_files(fresh.local_cache_prefix) == []


def test_cold_s3_overrun_on_final_attempt_raises(fresh):
    calls = []

    def fake(self, Fileobj, ExtraArgs=None, Callback=None, Config=None):
        calls.append(1)
        Fileobj.write(SMALL_CONTENT + b"X")

    with patch.object(boto3.s3.inject, "object_download_fileobj", fake), \
            patch("datamanifest.datamanifest.time.sleep") as mock_sleep:
        with pytest.raises(FileMismatchError, match="Size mismatch"):
            fresh.sync_record("small.txt")
    mock_sleep.assert_not_called()
    assert len(calls) == 3
    _assert_cold_failed(fresh, "small.txt")


def test_cold_s3_streaming_error_retry_leaves_no_tmp(fresh):
    calls = []

    def fake(self, Fileobj, ExtraArgs=None, Callback=None, Config=None):
        calls.append(1)
        Fileobj.write(SMALL_CONTENT[:5])
        if len(calls) == 1:
            raise botocore.exceptions.ResponseStreamingError(error=Exception("boom"))
        Fileobj.write(SMALL_CONTENT[5:])

    with patch.object(boto3.s3.inject, "object_download_fileobj", fake), \
            patch("datamanifest.datamanifest.time.sleep"):
        fresh.sync_record("small.txt")
    assert len(calls) == 2
    with open(fresh.get_local_cache_path("small.txt"), "rb") as fp:
        assert fp.read() == SMALL_CONTENT
    assert _tmp_files(fresh.local_cache_prefix) == []


def test_cold_s3_no_already_exists_error_when_racer_already_installed(fresh):
    """Regression for the removed check at the top of the cold branch (R5): a racer that
    already installed the correct file at the final cache path before our download even
    starts streaming no longer raises "already exists (this is unexpected)"."""
    cache_path = fresh.get_local_cache_path("small.txt")

    def fake(self, Fileobj, ExtraArgs=None, Callback=None, Config=None):
        os.makedirs(os.path.dirname(cache_path), exist_ok=True)
        with open(cache_path, "wb") as fp:
            fp.write(SMALL_CONTENT)
        Fileobj.write(SMALL_CONTENT)

    with patch.object(boto3.s3.inject, "object_download_fileobj", fake):
        fresh.sync_record("small.txt")
    with open(cache_path, "rb") as fp:
        assert fp.read() == SMALL_CONTENT
    assert _tmp_files(fresh.local_cache_prefix) == []


# --- R5: multi-process cold fetch --------------------------------------------

def _cold_fetch_worker(manifest_path, co, cache, key, barrier):
    dm = DataManifest(manifest_path, checkout_prefix=co, local_cache_prefix=cache)
    barrier.wait(timeout=120)
    dm.sync(keys=[key])
    dm.close()


def test_multiprocess_cold_fetch(s3_manifest, tmp_path):
    manifest_path, big = s3_manifest
    co, cache = str(tmp_path / "co"), str(tmp_path / "cache")
    os.makedirs(co)
    os.makedirs(cache)
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(6)
    procs = [
        ctx.Process(target=_cold_fetch_worker, args=(manifest_path, co, cache, "big.bin", barrier))
        for _ in range(6)
    ]
    for p in procs:
        p.start()
    try:
        for p in procs:
            p.join(300)
    finally:
        for p in procs:
            if p.is_alive():
                p.terminate()
                p.join()
    assert [p.exitcode for p in procs] == [0] * 6

    dm = DataManifest(manifest_path, checkout_prefix=co, local_cache_prefix=cache)
    record = dm.get("big.bin", validate=False)
    cache_path = dm.get_local_cache_path("big.bin")
    assert _md5(cache_path) == record.md5sum == hashlib.md5(big).hexdigest()
    assert os.path.realpath(record.path) == os.path.realpath(cache_path)
    assert _tmp_files(cache) == [] and _tmp_files(co) == []
    dm.close()


# --- R5: symlink thread races (no S3) -----------------------------------------

KEY = "d/f.txt"


def _manifest(tmp, checkout, cache):
    """Write a one-record manifest by hand, create its cache file, and open it."""
    path = os.path.join(tmp, "race.data_manifest.tsv")
    if not os.path.exists(path):
        with open(path, "w") as f:
            f.write("#MANIFEST_VERSION=3\n")
            f.write("#REMOTE_DATA_MIRROR_URI=s3://test-bucket/test-prefix\n")
            f.write("#LOCAL_CACHE_PATH_SUFFIX=./test_cache/\n")
            f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
            f.write(f"{KEY}\tv1\t{'a' * 32}\th1\t3\t\t\n")
    os.makedirs(checkout, exist_ok=True)
    dm = DataManifest(path, checkout_prefix=checkout, local_cache_prefix=cache)
    cache_path = dm.get_local_cache_path(KEY)
    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    with open(cache_path, "w") as fp:
        fp.write("abc")
    return dm


def _race(instances):
    """Run _update_local_checkout(KEY) on each instance in its own thread, behind a barrier.
    Returns one exception (or None) per instance."""
    barrier = threading.Barrier(len(instances))
    errors = [None] * len(instances)

    def run(i):
        barrier.wait()
        try:
            instances[i]._update_local_checkout(KEY)
        except Exception as e:
            errors[i] = e

    threads = [threading.Thread(target=run, args=(i,)) for i in range(len(instances))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


def test_race_same_target(tmp_path):
    co = str(tmp_path / "co")
    dm = _manifest(str(tmp_path), co, str(tmp_path / "cache"))
    assert _race([dm] * 16) == [None] * 16
    assert os.path.realpath(dm._data[KEY].path) == os.path.realpath(dm.get_local_cache_path(KEY))
    assert _tmp_files(co) == []


def test_race_different_targets(tmp_path):
    co = str(tmp_path / "co")
    a = _manifest(str(tmp_path), co, str(tmp_path / "cache_a"))
    b = _manifest(str(tmp_path), co, str(tmp_path / "cache_b"))
    errors = _race([a, b] * 8)
    a_errors, b_errors = errors[0::2], errors[1::2]
    a_failed = all(isinstance(e, FileMismatchError) for e in a_errors)
    b_failed = all(isinstance(e, FileMismatchError) for e in b_errors)
    assert a_failed != b_failed
    winner = b if a_failed else a
    assert all(e is None for e in (b_errors if a_failed else a_errors))
    assert os.path.realpath(a._data[KEY].path) == os.path.realpath(winner.get_local_cache_path(KEY))
    assert _tmp_files(co) == []


def _dangle(dm, tmp_path):
    link = dm._data[KEY].path
    os.makedirs(os.path.dirname(link), exist_ok=True)
    os.symlink(str(tmp_path / "gone" / "missing"), link)
    assert os.path.islink(link) and not os.path.exists(link)


def test_race_heal_dangling_same_target(tmp_path):
    co = str(tmp_path / "co")
    dm = _manifest(str(tmp_path), co, str(tmp_path / "cache"))
    _dangle(dm, tmp_path)
    assert _race([dm] * 16) == [None] * 16
    assert os.path.realpath(dm._data[KEY].path) == os.path.realpath(dm.get_local_cache_path(KEY))
    assert _tmp_files(co) == []


def test_race_heal_dangling_different_targets(tmp_path):
    co = str(tmp_path / "co")
    a = _manifest(str(tmp_path), co, str(tmp_path / "cache_a"))
    b = _manifest(str(tmp_path), co, str(tmp_path / "cache_b"))
    _dangle(a, tmp_path)
    errors = _race([a, b] * 8)
    assert all(e is None or isinstance(e, FileMismatchError) for e in errors)
    final = os.path.realpath(a._data[KEY].path)
    targets = {os.path.realpath(a.get_local_cache_path(KEY)), os.path.realpath(b.get_local_cache_path(KEY))}
    assert final in targets
    assert _tmp_files(co) == []


def test_update_local_checkout_regular_file_race_raises_file_mismatch(tmp_path):
    """A regular (non-symlink) file created at the checkout path between the exists()
    check and os.symlink() raises FileMismatchError with "exists and is not a symlink"
    (the FileExistsError + readlink-OSError path). Constructed deterministically: the
    patched os.symlink simulates the racer by dropping a plain file, then raising."""
    co = str(tmp_path / "co")
    dm = _manifest(str(tmp_path), co, str(tmp_path / "cache"))
    link = dm._data[KEY].path

    def racing_symlink(src, dst):
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        with open(dst, "w") as fp:
            fp.write("not a symlink")
        raise FileExistsError(dst)

    with patch("datamanifest.datamanifest.os.symlink", side_effect=racing_symlink):
        with pytest.raises(FileMismatchError, match="exists and is not a symlink"):
            dm._update_local_checkout(KEY)
    assert os.path.exists(link) and not os.path.islink(link)


def test_symlinked_cache_prefix(tmp_path):
    real_cache = tmp_path / "elsewhere" / "real_cache"
    real_cache.mkdir(parents=True)
    cache_link = tmp_path / "cache_link"
    os.symlink(str(real_cache), str(cache_link))
    co = str(tmp_path / "co")
    dm = _manifest(str(tmp_path), co, str(cache_link))
    real_file = os.path.realpath(dm.get_local_cache_path(KEY))
    assert real_file.startswith(str(real_cache))

    dm._update_local_checkout(KEY)
    dm._update_local_checkout(KEY)  # same-target compare in the exists() branch
    assert os.path.realpath(dm._data[KEY].path) == real_file

    os.unlink(dm._data[KEY].path)
    assert _race([dm, dm]) == [None, None]
    assert os.path.realpath(dm._data[KEY].path) == real_file
    assert _tmp_files(co) == []
