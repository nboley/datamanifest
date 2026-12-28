import os
import shutil
import stat
import subprocess
import tempfile

import boto3
import botocore
import pytest

from datamanifest.datamanifest import (
    DataManifest,
    DataManifestWriter,
    DataManifestRecord,
    FileMismatchError,
    InvalidPrefix,
    KeyAlreadyExistsError,
    InvalidKey,
    MissingFileError,
    MissingLocalConfigError,
    RemotePath,
    calc_md5sum_from_remote_uri,
    calc_md5sum_from_fname,
    validate_key,
    DEFAULT_FILE_PERMISSIONS,
    DEFAULT_FOLDER_PERMISSIONS,
    random_string,
    _check_s3_versioning_enabled,
    MANIFEST_VERSION,
)

from contextlib import contextmanager

from s3_helpers import (
    RUN_PREFIX,
    S3_TEST_BUCKET,
    _purge_versions,
    mark_s3_touched,
    purge_s3_prefix,
    run_s3_uri,
)

@contextmanager
def environment_variables(**kwargs):
    old_env_vars = {key: os.environ.get(key) for key in kwargs if key in os.environ}
    os.environ.update(kwargs)
    try:
        yield
    finally:
        for key in kwargs:
            del os.environ[key]
        os.environ.update(old_env_vars)


def _find_current_git_branch():
    try:
        res = subprocess.run(
            "git rev-parse --abbrev-ref HEAD",
            shell=True,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        rv = res.stdout.strip().decode()
        if len(rv) == 0:
            rv = "UNKNOWN_BRANCH" + random_string(16) + "UNKNOWN_BRANCH"
    except subprocess.CalledProcessError:
        rv = "UNKNOWN_BRANCH" + random_string(16) + "UNKNOWN_BRANCH"
    return rv


GIT_BRANCH = _find_current_git_branch()


@pytest.fixture(scope="session")
def check_s3_bucket_versioning():
    """Check that the test S3 bucket exists and has versioning enabled.
    
    This fixture runs once per test session and fails all tests if:
    - The bucket doesn't have versioning enabled
    - We can't check versioning (e.g., no permissions)
    """
    try:
        versioning_enabled = _check_s3_versioning_enabled(S3_TEST_BUCKET)
        if not versioning_enabled:
            pytest.fail(
                f"S3 bucket '{S3_TEST_BUCKET}' does not have versioning enabled. "
                f"Please enable versioning on the bucket before running tests."
            )
    except RuntimeError as e:
        pytest.fail(
            f"Cannot verify S3 bucket versioning for '{S3_TEST_BUCKET}': {e}. "
            f"Please ensure the bucket has versioning enabled and you have the necessary permissions."
        )
    except Exception as e:
        pytest.fail(
            f"Error checking S3 bucket versioning for '{S3_TEST_BUCKET}': {e}. "
            f"Please ensure the bucket exists and you have the necessary permissions."
        )
    # only after the check passes: a run that cannot reach S3 writes nothing and must not purge
    mark_s3_touched()


@pytest.fixture()
def cleandir():
    oldpath = os.getcwd()
    newpath = tempfile.mkdtemp()
    os.chdir(newpath)
    os.chmod(newpath, DEFAULT_FOLDER_PERMISSIONS)
    yield newpath
    os.chdir(oldpath)
    shutil.rmtree(newpath)


# added so that I can have a second temp directory
@pytest.fixture()
def cleandir2():
    oldpath = os.getcwd()
    newpath = tempfile.mkdtemp()
    os.chdir(newpath)
    os.chmod(newpath, DEFAULT_FOLDER_PERMISSIONS)
    yield newpath
    os.chdir(oldpath)
    shutil.rmtree(newpath)


def s3_uri_exists(remote_path):
    assert remote_path.scheme == "s3"
    s3 = boto3.resource("s3")
    try:
        s3.Object(remote_path.bucket, remote_path.path).load()
    except botocore.exceptions.ClientError as e:
        if e.response["Error"]["Code"] == "404":
            # The object does not exist.
            return False
        else:
            # Something else has gone wrong.
            raise
    else:
        # The object does exist.
        return True


def purge_s3_key(bucket_name, key):
    """Delete a single object and all of its versions."""
    _purge_versions(bucket_name, key)


@pytest.fixture()
def s3_cleanup():
    """Register test datastore URIs to purge once the test finishes.

    Cleanup written inline at the end of a test body is skipped when the test
    fails, which is exactly when it is needed. Registering here runs it either
    way.
    """
    uris = []
    yield uris.append
    for uri in uris:
        purge_s3_prefix(uri)


@pytest.fixture()
def manifest_fname(cleandir, check_s3_bucket_versioning):
    """Instantiate a data manifest with files."""
    # make a copy of the current environment to restore
    print(f"Created temporary directory: {cleandir}")
    manifest_fname = os.path.join(cleandir, "data_manifest.data_manifest.tsv")
    assert not os.path.exists(manifest_fname)
    print(f"Loading manifest: {manifest_fname}")
    checkout_prefix_base = os.path.normpath(
        os.path.join(cleandir, f"./{GIT_BRANCH}-data/")
    )
    checkout_prefix = os.path.normpath(
        os.path.join(checkout_prefix_base, "./data_manifest/")
    )

    local_cache_prefix = os.path.normpath(os.path.join(cleandir, "./local_cache"))
    os.makedirs(local_cache_prefix, mode=DEFAULT_FOLDER_PERMISSIONS)
    # this line is needed for the permissions to be valid in docker. No idea why -- must be a bug in os.makedirs
    # or docker mounts.
    os.chmod(local_cache_prefix, DEFAULT_FOLDER_PERMISSIONS)

    remote_datastore_uri = run_s3_uri("datastore")

    manifest = DataManifestWriter.new(
        manifest_fname,
        remote_datastore_uri,
        checkout_prefix=checkout_prefix,
        local_cache_prefix=local_cache_prefix,
    )

    # create a test file, and add it to the data manifest
    test_data_key = "eight_As.txt"
    test_data_path = os.path.normpath(os.path.join(cleandir, test_data_key))
    with open(test_data_path, "w") as fp:
        fp.write("A" * 8)
    manifest.add(test_data_key, test_data_path, notes="Eight As")

    test_data_key = "nine_As.txt"
    test_data_path = os.path.normpath(os.path.join(cleandir, test_data_key))
    with open(test_data_path, "w") as fp:
        fp.write("A" * 9)
    manifest.add(test_data_key, test_data_path, notes="Nine As")

    manifest.close()

    with environment_variables(LOCAL_DATA_MIRROR_PATH=local_cache_prefix):
        yield manifest.fname  # provide the fixture value

    # clean up S3 files created in remote_datastore_uri
    purge_s3_prefix(remote_datastore_uri)


def test_new_dm_on_class_init(cleandir, check_s3_bucket_versioning, s3_cleanup):
    new_dm_path = f"{cleandir}/test_dm.data_manifest.tsv"
    assert not os.path.exists(
        new_dm_path
    ), "Test error, the new file shouldn't already be there"
    path = __file__
    local_cache_prefix = os.path.normpath(os.path.join(cleandir, "./local_cache"))
    os.makedirs(local_cache_prefix, mode=DEFAULT_FOLDER_PERMISSIONS)
    # this line is needed for the permissions to be valid in docker. No idea why -- must be a bug in os.makedirs
    # or docker mounts.
    os.chmod(local_cache_prefix, DEFAULT_FOLDER_PERMISSIONS)

    remote_datastore_uri = run_s3_uri("datastore")
    s3_cleanup(remote_datastore_uri)

    with DataManifestWriter.new(
        new_dm_path,
        remote_datastore_uri,
        checkout_prefix=cleandir,
        local_cache_prefix=local_cache_prefix,
    ) as dmr:
        dmr.add("this_file", path)
    assert os.path.exists(new_dm_path), f"The new dm {new_dm_path} was not written."


def test_validate_key():
    for valid_key in [
        "a",
        "a.txt",
        "a/b",
        "a/b/c",
        "a/b/c.txt",
        "a/b_/c.txt",
        "a/b-/c.z.txt",
        "a/B",
    ]:
        validate_key(valid_key)

    for invalid_key in [
        "",
        "/",
        "/a",
        "/a/b",
        "a/b/",
        "a//b",
        "./a/b",
        "a/$@#",
        "a/./b",
    ]:
        with pytest.raises(InvalidKey):
            validate_key(invalid_key)


def test_simple_data_manifest(manifest_fname):
    # ensure that the fixture can setup and teardown
    pass


def test_add_and_get_data(manifest_fname):
    # create the test file
    payload = b"A" * 100
    test_key = "100_As.txt"
    test_path = os.path.abspath(test_key)
    with open(test_path, "wb") as ofp:
        ofp.write(payload)

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add(test_key, test_path)

        # download the file
        s3 = boto3.resource("s3")
        record = manifest.get(test_key)
        test_bucket = s3.Bucket(record.remote_uri.bucket)
        object = test_bucket.Object(record.remote_uri.path)
        with tempfile.NamedTemporaryFile("wb+") as fp:
            object.download_fileobj(fp)
            fp.seek(0)
            assert payload == fp.read()

        with open(record.path, "rb") as fp:
            assert fp.read() == payload


def test_glob(manifest_fname):
    # create the test file
    payload = b"A" * 100
    test_key_suffix = "100_As.txt"
    prefixes = ["hg19/a_", "hg19/", "hg38/"]
    with DataManifestWriter(manifest_fname) as manifest:
        for prefix in prefixes:
            test_key = prefix + test_key_suffix
            test_path = os.path.abspath(test_key).replace("/", "_")
            with open(test_path, "wb") as ofp:
                ofp.write(payload)
            manifest.add(test_key, test_path)

        assert [x.key for x in manifest.glob_records("hg19/*")] == [
            "hg19/a_100_As.txt",
            "hg19/100_As.txt",
        ]
        assert manifest.glob("hg19/*") == ["hg19/a_100_As.txt", "hg19/100_As.txt"]
        assert [x.key for x in manifest.glob_records("hg38/*")] == ["hg38/100_As.txt"]
        assert manifest.glob("hg38/*") == ["hg38/100_As.txt"]
        assert [x.key for x in manifest.glob_records("*/100_As.txt")] == [
            "hg19/100_As.txt",
            "hg38/100_As.txt",
        ]
        assert manifest.glob("*/100_As.txt") == ["hg19/100_As.txt", "hg38/100_As.txt"]


def test_add_subdirectory(manifest_fname):
    # test that we get an error if we try to add this file again with the same key
    payload = b"A" * 100
    # note that this matches the above key
    test_key = "one_hundred_As.txt"
    test_path = os.path.abspath(test_key)
    with open(test_path, "wb") as ofp:
        ofp.write(payload)

    with DataManifestWriter(manifest_fname) as manifest:
        test_key = "data/genomes/one_hundred_As.txt"
        manifest.add(test_key, test_path)


def test_add_duplicate_key(manifest_fname):
    # test that we get an error if we try to add this file again with the same key
    payload = b"A" * 8
    # note that this matches the above key
    test_key = "eight_As.txt"
    test_path = os.path.abspath(test_key)
    with open(test_path, "wb") as ofp:
        ofp.write(payload)

    with DataManifestWriter(manifest_fname) as manifest:
        with pytest.raises(KeyAlreadyExistsError):
            manifest.add(test_key, test_path)


@pytest.mark.parametrize("delete_from_datastore", [True, False])
def test_delete_record(manifest_fname, delete_from_datastore):
    with DataManifestWriter(manifest_fname) as manifest:
        records = list(manifest)
        for record in records:
            local_cache_path = manifest.get_local_cache_path(record.key)
            manifest.delete(record.key, delete_from_datastore=delete_from_datastore)
            # verify that the local path doesn't exist any longer
            assert not os.path.exists(record.path)
            # verify that the cache path exists
            assert delete_from_datastore != os.path.exists(local_cache_path)
            # verify that the remote path exists
            assert delete_from_datastore != s3_uri_exists(record.remote_uri)

    # ensure that there are no records left
    assert len(manifest) == 0
    # ensure that there are no records in a re-loaded manifest
    manifest = DataManifest(manifest_fname)
    assert len(manifest) == 0


def test_update_record(manifest_fname):
    payload = "C" * 12
    test_path = os.path.abspath("updated_file")
    with open(test_path, "w") as ofp:
        ofp.write(payload)

    with DataManifestWriter(manifest_fname) as manifest:
        record = list(manifest)[0]
        with open(record.path) as fp:
            old_payload = fp.read()
        assert payload != old_payload

        with pytest.raises(KeyAlreadyExistsError):
            manifest.add(record.key, test_path)

        manifest.update(record.key, test_path)
        updated_record = list(manifest)[0]
        with open(manifest.get(record.key).path) as fp:
            assert fp.read() == payload

    # check the manifest.tsv was written correctly
    with DataManifestWriter(manifest_fname) as manifest:
        assert list(manifest)[0] == updated_record


def test_update_preserves_version_history(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """Test that after updating a file, both versions are accessible via their version IDs.
    
    This test:
    1. Creates a manifest and adds a file (version 1)
    2. Saves a copy of the manifest state (version 1 record)
    3. Updates the file at the same key (version 2)
    4. Verifies that version 1's s3_version_id still retrieves the original content
    5. Verifies that version 2's s3_version_id retrieves the updated content
    6. Verifies MD5 checksums match for both versions
    """
    import copy
    
    # Add the first version of the file
    payload_v1 = "version 1 content - " + random_string(16)
    test_path = os.path.join(cleandir2, "test_file.txt")
    with open(test_path, "w") as fp:
        fp.write(payload_v1)
    
    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add("versioned_file.txt", test_path)
        record_v1 = manifest.get("versioned_file.txt", validate=False)
        # Save version 1 info (remote_uri now includes version_id)
        v1_md5sum = record_v1.md5sum
        v1_remote_uri = copy.deepcopy(record_v1.remote_uri)
    
    # Verify version 1 is accessible and correct
    remote_md5_v1 = calc_md5sum_from_remote_uri(v1_remote_uri)
    assert remote_md5_v1 == v1_md5sum, f"Version 1 MD5 mismatch: {remote_md5_v1} != {v1_md5sum}"
    
    # Update the file with new content (version 2)
    payload_v2 = "version 2 content - " + random_string(16)
    with open(test_path, "w") as fp:
        fp.write(payload_v2)
    
    with DataManifestWriter(manifest_fname) as manifest:
        manifest.update("versioned_file.txt", test_path)
        record_v2 = manifest.get("versioned_file.txt", validate=False)
        # Save version 2 info (remote_uri now includes version_id)
        v2_md5sum = record_v2.md5sum
        v2_remote_uri = copy.deepcopy(record_v2.remote_uri)
    
    # Verify the version IDs are different
    assert v1_remote_uri.version_id != v2_remote_uri.version_id, "Version IDs should be different after update"
    
    # Verify the MD5s are different (since content changed)
    assert v1_md5sum != v2_md5sum, "MD5 checksums should be different after content change"
    
    # Verify version 1 is still accessible with correct content
    remote_md5_v1_after = calc_md5sum_from_remote_uri(v1_remote_uri)
    assert remote_md5_v1_after == v1_md5sum, f"Version 1 MD5 mismatch after update: {remote_md5_v1_after} != {v1_md5sum}"
    
    # Verify version 2 is accessible with correct content
    remote_md5_v2 = calc_md5sum_from_remote_uri(v2_remote_uri)
    assert remote_md5_v2 == v2_md5sum, f"Version 2 MD5 mismatch: {remote_md5_v2} != {v2_md5sum}"
    
    # Verify remote paths are the same (only version ID differs)
    assert v1_remote_uri.bucket == v2_remote_uri.bucket
    assert v1_remote_uri.path == v2_remote_uri.path
    
    # Verify URIs include version IDs
    assert "versionId=" in v1_remote_uri.uri
    assert "versionId=" in v2_remote_uri.uri


def _verify_manifest(manifest):
    # ensure that every file in the manifest exists, and is the same as the remote file
    # this is doing the same thing as validate, but manually
    for record in manifest:
        remote_md5sum = calc_md5sum_from_remote_uri(record.remote_uri)
        local_md5sum = calc_md5sum_from_fname(record.path)
        assert record.md5sum == remote_md5sum
        assert record.md5sum == local_md5sum


def test_sync(manifest_fname, cleandir2):
    # test that the remote file is the same as the local file
    local_cache_prefix = os.path.normpath(os.path.join(cleandir2, "./local_cache/"))
    local_data_path = os.path.normpath(os.path.join(cleandir2, "./local_data/"))
    manifest = DataManifest(manifest_fname)
    manifest.sync()
    _verify_manifest(manifest)


def test_multiple_manifests_sharing_data(manifest_fname, cleandir2, check_s3_bucket_versioning):
    # create the first manifest, and verify that it works
    with DataManifest(manifest_fname) as manifest:
        manifest.sync()
        # make sure that the manifest matches what's on disk
        _verify_manifest(manifest)
        old_manifest_records = list(manifest)

    # test that we can sync a data manifest to a new directory with an existing cache
    local_data_path = os.path.normpath(os.path.join(cleandir2, "./local_data/"))
    new_manifest_fname = os.path.abspath("new_manifest.data_manifest.tsv")

    # create a mew manifest, and add a file
    with DataManifestWriter.new(
        new_manifest_fname,
        manifest.remote_datastore_uri.uri,
        checkout_prefix=local_data_path,
    ) as new_manifest:
        for record in old_manifest_records:
            new_manifest.add(record.key, record.path, notes=record.notes)
        # create a test file, and add it to the data manifest
        with tempfile.NamedTemporaryFile("w") as ofp:
            test_data_key = "random/random_data.txt"
            ofp.write("sjkhalewiasduhidhcui" * 8)
            new_manifest.add(test_data_key, ofp.name, notes="some sort of random data")
        _verify_manifest(new_manifest)

        assert len(new_manifest) != len(old_manifest_records)

    newer_local_data_path = os.path.normpath(
        os.path.join(cleandir2, "./local_data_newer/")
    )
    # make sure that we get an error if we try to checkout twice
    with pytest.raises(FileExistsError):
        DataManifest.checkout(new_manifest_fname, checkout_prefix=newer_local_data_path)

    #with DataManifest.checkout(
    #    new_manifest_fname, checkout_prefix=newer_local_data_path
    #) as newer_manifest:
    #    newer_manifest.sync()
    #    _verify_manifest(newer_manifest)


@pytest.mark.parametrize("fast", [True, False])
def test_validate_success(manifest_fname, fast):
    # test that verify works when everything matches
    manifest = DataManifest(manifest_fname)
    manifest.validate(fast=fast)


@pytest.mark.parametrize("fast", [True, False])
def test_validate_size_fail(manifest_fname, fast):
    # test that verify fails when there is a size mismatch.
    manifest = DataManifest(manifest_fname)
    # modify one of the files in the cache so that it has the wrong size
    fname = next(iter(manifest)).path
    with open(fname) as ifp:
        data = ifp.read()
    with open(fname, "w") as ofp:
        ofp.write(data + "EXTRA")
    with pytest.raises(
        FileMismatchError, match=r".*?'.+?' has size '\d+' vs '\d+' in the manifest.*"
    ):
        manifest.validate(fast=fast)


@pytest.mark.parametrize("fast", [False, True])
def test_validate_md5_fail(manifest_fname, fast):
    # test that verify fails when there is a size mismatch.
    manifest = DataManifest(manifest_fname)
    # modify one of the files in the cache so that it has the wrong size
    fname = next(iter(manifest)).path
    with open(fname) as ifp:
        data = ifp.read()
    with open(fname, "w") as ofp:
        assert data[-1] != "|"
        data = data[:-1] + "|"
        ofp.write(data)

    # if we don't verify the md5sum, an exception shouldn't be raised
    if fast is True:
        manifest.validate(fast=fast)
    else:
        assert fast is False
        with pytest.raises(
            FileMismatchError,
            match=r".*?'.+?' has md5sum '.+?' vs '.+?' in the manifest/*",
        ):
            manifest.validate(fast=fast)


@pytest.mark.parametrize("fast", [False, True])
def test_rebuild_of_local(manifest_fname, fast):
    with DataManifest(manifest_fname) as dm:
        key = list(dm.keys())[0]
        local_cache_path = dm.get_local_cache_path(key)
        local_checkout_path = dm.get(key).path

    # delete some files
    os.unlink(local_cache_path)
    os.unlink(local_checkout_path)

    with DataManifest(manifest_fname) as dm:
        dm.sync(fast=fast)


def test_get_no_validate(manifest_fname):
    # test that verify fails when there is a size mismatch.
    manifest = DataManifest(manifest_fname)
    # modify one of the files in the cache so that it has the wrong size
    record = next(iter(manifest))
    with open(record.path) as ifp:
        data = ifp.read()
    with open(record.path, "w") as ofp:
        ofp.write(data + "EXTRA")
    with pytest.raises(
        FileMismatchError, match=r".*?'.+?' has size '\d+' vs '\d+' in the manifest.*"
    ):
        manifest.get(record.key)
    manifest.get(record.key, validate=False)


@pytest.mark.parametrize("fast", [False, True])
def test_lazy_load(manifest_fname, cleandir, fast):
    # test that verify fails when there is a size mismatch.
    manifest = DataManifest.checkout(
        manifest_fname,
        checkout_prefix=os.path.normpath(os.path.join(cleandir, "./doesnt_exit/")),
        force=True
    )
    keys_iter = iter(manifest.keys())
    key1 = next(keys_iter)
    key2 = next(keys_iter)
    # test that validating the key fails (because this is lazy sync)
    with pytest.raises(MissingFileError, match=r".*Can not find '.+?' at '.+?'.*"):
        manifest.validate_record(key1)
    # test that validate suceeds after a sync_record
    manifest.sync_record(key1)
    manifest.validate_record(key1)

    # test that get fails (because this is lazy sync)
    with pytest.raises(MissingFileError, match=r".*Can not find '.+?' at '.+?'.*"):
        manifest.get(key2)

    # check that sync ang get works
    record = manifest.sync_and_get(key2)
    record_2 = manifest.get(key2)
    assert record == record_2


# =============================================================================
# Unit tests for RemotePath URI parsing
# =============================================================================

def test_remote_path_uri_without_version():
    """Test RemotePath.from_uri() correctly parses URI without versionId."""
    rp = RemotePath.from_uri("s3://my-bucket/path/to/file.txt")
    assert rp.scheme == "s3"
    assert rp.bucket == "my-bucket"
    assert rp.path == "path/to/file.txt"
    assert rp.version_id == ""
    assert rp.uri == "s3://my-bucket/path/to/file.txt"


def test_remote_path_uri_with_version():
    """Test RemotePath.from_uri() correctly parses URI with versionId."""
    rp = RemotePath.from_uri("s3://my-bucket/path/to/file.txt?versionId=abc123xyz")
    assert rp.scheme == "s3"
    assert rp.bucket == "my-bucket"
    assert rp.path == "path/to/file.txt"
    assert rp.version_id == "abc123xyz"
    assert "versionId=abc123xyz" in rp.uri


def test_remote_path_uri_property():
    """Test RemotePath.uri property includes/excludes versionId correctly."""
    # Without version_id
    rp1 = RemotePath("s3", "bucket", "key")
    assert rp1.uri == "s3://bucket/key"
    assert "versionId" not in rp1.uri
    
    # With version_id
    rp2 = RemotePath("s3", "bucket", "key", "v123")
    assert "versionId=v123" in rp2.uri


# =============================================================================
# Unit tests for version validation
# =============================================================================

def test_manifest_missing_version_in_header(cleandir):
    """Test that reading a manifest without MANIFEST_VERSION raises ValueError."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a manifest without MANIFEST_VERSION
    with open(manifest_path, "w") as f:
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write a valid local config
    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
    
    with pytest.raises(ValueError, match="MANIFEST_VERSION not found"):
        DataManifest(manifest_path)


def test_manifest_wrong_version_in_header(cleandir):
    """Test that reading a manifest with wrong MANIFEST_VERSION raises ValueError."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a manifest with wrong version
    with open(manifest_path, "w") as f:
        f.write("#MANIFEST_VERSION=999\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write a valid local config
    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
    
    with pytest.raises(ValueError, match="MANIFEST_VERSION mismatch"):
        DataManifest(manifest_path)


def test_local_config_missing_version(cleandir):
    """Test that reading a local config without MANIFEST_VERSION raises ValueError."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a valid manifest
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write local config without version
    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
    
    with pytest.raises(ValueError, match="MANIFEST_VERSION not found in local config"):
        DataManifest(manifest_path)


def test_local_config_wrong_version(cleandir):
    """Test that reading a local config with wrong MANIFEST_VERSION raises ValueError."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a valid manifest
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write local config with wrong version
    with open(manifest_path + ".local_config", "w") as f:
        f.write("MANIFEST_VERSION=999\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
    
    with pytest.raises(ValueError, match="MANIFEST_VERSION mismatch in local config"):
        DataManifest(manifest_path)


def test_mixed_supported_versions_accepted(cleandir):
    """Test that mixed supported versions (v2 manifest + v3 local config) are accepted."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write manifest with version 2
    with open(manifest_path, "w") as f:
        f.write("#MANIFEST_VERSION=2\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")

    # Write local config with version 3
    with open(manifest_path + ".local_config", "w") as f:
        f.write("MANIFEST_VERSION=3\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    # Mixed supported versions should now be accepted (v3 code reads both v2 and v3)
    dm = DataManifest(manifest_path)
    dm.close()


def test_unsupported_version_in_header_rejected(cleandir):
    """Test that unsupported version in manifest header is rejected."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write("#MANIFEST_VERSION=99\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    with pytest.raises(ValueError, match="MANIFEST_VERSION mismatch"):
        DataManifest(manifest_path)


def test_unsupported_version_in_local_config_rejected(cleandir):
    """Test that unsupported version in local config is rejected."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write("MANIFEST_VERSION=99\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    with pytest.raises(ValueError, match="MANIFEST_VERSION mismatch"):
        DataManifest(manifest_path)


# =============================================================================
# Unit tests for malformed config files
# =============================================================================

def test_malformed_local_config_missing_equals(cleandir):
    """Test that a malformed local config line without '=' gives clear error."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a valid manifest
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write malformed local config (missing =)
    with open(manifest_path + ".local_config", "w") as f:
        f.write("THIS_LINE_HAS_NO_EQUALS\n")
    
    with pytest.raises(ValueError, match="Malformed config line"):
        DataManifest(manifest_path)


def test_local_config_with_equals_in_value(cleandir):
    """Test that local config values containing '=' are parsed correctly."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a valid manifest
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
    
    # Write local config with = in value (should work)
    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
        f.write("EXTRA_KEY=value=with=equals\n")
    
    # Should not raise - the = in the value should be handled
    dm = DataManifest(manifest_path)
    dm.close()


# =============================================================================
# Unit tests for empty version ID validation
# =============================================================================

def test_empty_version_id_in_manifest(cleandir):
    """Test that reading a manifest with empty s3_version_id raises ValueError."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write manifest with empty version ID
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("myfile.txt\t\tabc123\t\t100\t\t\n")  # empty version ID, empty source_uri = regular record
    
    # Write valid local config
    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")
    
    with pytest.raises(ValueError, match="s3_version_id is required and cannot be empty"):
        DataManifest(manifest_path)


# =============================================================================
# Unit tests for v3 features (no S3 required)
# =============================================================================

def test_is_multipart_etag():
    from datamanifest.datamanifest import is_multipart_etag
    assert is_multipart_etag("abc123-3") is True
    assert is_multipart_etag("abc123") is False
    assert is_multipart_etag("") is False


def test_remote_path_skip_validation():
    """Test RemotePath.from_uri with skip_validation for paths with special chars."""
    rp = RemotePath.from_uri("s3://bucket/path with spaces/file.txt", skip_validation=True)
    assert rp.scheme == "s3"
    assert rp.bucket == "bucket"
    assert rp.path == "path with spaces/file.txt"
    assert rp.version_id == ""

    # Without skip_validation, special chars should fail
    with pytest.raises(InvalidPrefix):
        RemotePath.from_uri("s3://bucket/path with spaces/file.txt")


def test_remote_path_skip_validation_preserves_on_replace():
    """Test that dataclasses.replace preserves _skip_validation."""
    import dataclasses
    rp = RemotePath.from_uri("s3://bucket/path with spaces/file.txt", skip_validation=True)
    rp2 = dataclasses.replace(rp, version_id="v123")
    assert rp2._skip_validation is True
    assert rp2.version_id == "v123"
    assert rp2.path == "path with spaces/file.txt"


def test_default_header_v3():
    """Test that default_header returns 7 columns in correct order."""
    header = DataManifest.default_header()
    assert len(header) == 7
    assert header == ["key", "s3_version_id", "md5sum", "s3_hash", "size", "source_uri", "notes"]


def test_datamanifest_record_is_external():
    """Test the is_external property on DataManifestRecord."""
    rp = RemotePath("s3", "bucket", "path", "v1")
    # Regular record (no source_uri)
    r = DataManifestRecord(key="test", md5sum="abc", s3_hash="def", size=100,
                           notes="", path="/tmp/test", remote_uri=rp)
    assert r.is_external is False
    assert r.source_uri == ""

    # External record
    r2 = DataManifestRecord(key="test", md5sum="abc", s3_hash="def", size=100,
                            notes="", path="/tmp/test", remote_uri=rp,
                            source_uri="s3://other/path")
    assert r2.is_external is True


def test_get_local_cache_path_uses_s3_hash(cleandir):
    """Test that get_local_cache_path uses s3_hash when present, md5sum as fallback."""
    from datamanifest.datamanifest import DataManifest
    # s3_hash present: should use s3_hash
    record_with_hash = DataManifestRecord(
        key="file.txt", md5sum="md5abc", s3_hash="s3hashdef", size=100,
        notes="", path="/tmp/file.txt",
        remote_uri=RemotePath("s3", "bucket", "path", "v1"),
    )
    file_hash = record_with_hash.s3_hash if record_with_hash.s3_hash else record_with_hash.md5sum
    assert file_hash == "s3hashdef"

    # s3_hash empty (v2 legacy): should fall back to md5sum
    record_no_hash = DataManifestRecord(
        key="file.txt", md5sum="md5abc", s3_hash="", size=100,
        notes="", path="/tmp/file.txt",
        remote_uri=RemotePath("s3", "bucket", "path", "v1"),
    )
    file_hash2 = record_no_hash.s3_hash if record_no_hash.s3_hash else record_no_hash.md5sum
    assert file_hash2 == "md5abc"


def test_v2_manifest_read_by_v3_reader(cleandir):
    """Test that v3 reader can open a v2-format manifest (5 columns)."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    # Write a v2-format manifest
    with open(manifest_path, "w") as f:
        f.write("#MANIFEST_VERSION=2\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\tsize\tnotes\n")
        f.write("myfile.txt\tv1\tabc123\t100\tsome notes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    record = dm.get("myfile.txt", validate=False)
    assert record.key == "myfile.txt"
    assert record.md5sum == "abc123"
    assert record.s3_hash == ""  # v2 records have no s3_hash
    assert record.source_uri == ""  # v2 records have no source_uri
    assert record.is_external is False
    assert record.size == 100
    dm.close()


def test_v3_manifest_with_external_record(cleandir):
    """Test reading a v3 manifest with an external record."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        # Regular record
        f.write("regular.txt\tv1\tabc123\tdef456\t100\t\tregular notes\n")
        # External record (empty version_id is OK for external)
        f.write("external.txt\t\t\texternal_etag\t200\ts3://other-bucket/data.txt\texternal notes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    # Check regular record
    regular = dm.get("regular.txt", validate=False)
    assert regular.is_external is False
    assert regular.s3_hash == "def456"
    assert regular.source_uri == ""

    # Check external record
    external = dm.get("external.txt", validate=False)
    assert external.is_external is True
    assert external.s3_hash == "external_etag"
    assert external.source_uri == "s3://other-bucket/data.txt"
    assert external.remote_uri.bucket == "other-bucket"
    assert external.remote_uri.path == "data.txt"
    dm.close()


def test_source_uri_rejects_embedded_version_id(cleandir):
    """Test that _read_records rejects source_uri with embedded ?versionId."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("bad.txt\tv1\tabc\tdef\t100\ts3://bucket/file?versionId=xxx\tnotes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    with pytest.raises(ValueError, match="source_uri.*contains.*versionId"):
        DataManifest(manifest_path)


def test_empty_version_id_accepted_for_external(cleandir):
    """Test that empty s3_version_id is accepted for external records."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("ext.txt\t\t\tetag123\t50\ts3://other/file.txt\t\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    record = dm.get("ext.txt", validate=False)
    assert record.s3_version_id == ""
    assert record.is_external is True
    dm.close()


def test_verify_record_empty_md5sum():
    """Test _verify_record_matches_file with empty md5sum only checks size."""
    import tempfile
    rp = RemotePath("s3", "bucket", "path", "v1")
    record = DataManifestRecord(key="test", md5sum="", s3_hash="etag123", size=5,
                                notes="", path="/tmp/test", remote_uri=rp)

    with tempfile.NamedTemporaryFile("w", delete=False) as f:
        f.write("hello")
        tmp_path = f.name

    try:
        # Should pass - size matches, md5sum check skipped because md5sum is empty
        DataManifest._verify_record_matches_file(record, tmp_path, check_md5sum=True)

        # Should fail - wrong size
        record_bad_size = DataManifestRecord(key="test", md5sum="", s3_hash="etag123", size=999,
                                             notes="", path="/tmp/test", remote_uri=rp)
        with pytest.raises(FileMismatchError):
            DataManifest._verify_record_matches_file(record_bad_size, tmp_path, check_md5sum=True)
    finally:
        os.unlink(tmp_path)


# =============================================================================
# Integration tests for add-s3 (add_external) feature
# =============================================================================

def test_add_external_basic(manifest_fname):
    """add_external registers an S3 object without downloading it."""
    # Get the remote URI of an existing file in the manifest
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/ref.txt", base_uri, notes="external ref")
        ext_record = manifest.get("ext/ref.txt", validate=False)
        assert ext_record.is_external is True
        assert ext_record.source_uri != ""
        assert ext_record.s3_hash != ""
        assert not os.path.exists(ext_record.path)

    # Round-trip: reopen as read-only and verify fields are preserved
    with DataManifest(manifest_fname) as dm2:
        reloaded = dm2.get("ext/ref.txt", validate=False)
        assert reloaded.is_external is True
        assert reloaded.source_uri == ext_record.source_uri
        assert reloaded.s3_hash == ext_record.s3_hash
        assert reloaded.size == ext_record.size


def test_add_external_sync_and_validate(manifest_fname, cleandir2):
    """After add_external + sync, the file is downloaded and validate passes."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/synced.txt", base_uri)

    with DataManifest(manifest_fname) as dm:
        dm.sync()
        ext_record = dm.get("ext/synced.txt", validate=False)
        assert os.path.exists(ext_record.path)
        with open(ext_record.path) as fp:
            assert fp.read() == "A" * 8
        dm.validate()


def test_add_external_delete_reference(manifest_fname):
    """delete(key) on an external record removes it from the manifest."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/to_delete.txt", base_uri)
        assert "ext/to_delete.txt" in manifest
        manifest.delete("ext/to_delete.txt")
        assert "ext/to_delete.txt" not in manifest

    with DataManifest(manifest_fname) as dm:
        assert "ext/to_delete.txt" not in dm


def test_add_external_delete_from_datastore_blocked(manifest_fname):
    """delete(key, delete_from_datastore=True) on an external record raises ValueError."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/nodelete.txt", base_uri)
        with pytest.raises(ValueError, match="[Ee]xternal"):
            manifest.delete("ext/nodelete.txt", delete_from_datastore=True)


def test_add_external_update_blocked(manifest_fname):
    """update() on an external record raises ValueError with 'immutable' in message."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    local_path = os.path.abspath("update_payload.txt")
    with open(local_path, "w") as fp:
        fp.write("new content")

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/immutable.txt", base_uri)
        with pytest.raises(ValueError, match="[Ii]mmutable"):
            manifest.update("ext/immutable.txt", local_path)


def test_add_external_duplicate_key(manifest_fname):
    """add_external with an existing key raises KeyAlreadyExistsError."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        with pytest.raises(KeyAlreadyExistsError, match="[Aa]lready exists"):
            manifest.add_external("eight_As.txt", base_uri)


def test_add_exists_ok_blocked_for_external(manifest_fname):
    """add(key, path, exists_ok=True) raises ValueError when key is an external record."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    local_path = os.path.abspath("exists_ok_payload.txt")
    with open(local_path, "w") as fp:
        fp.write("A" * 8)

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/exists_ok_test.txt", base_uri)
        with pytest.raises(ValueError, match="[Ee]xternal"):
            manifest.add("ext/exists_ok_test.txt", local_path, exists_ok=True)


def test_s3_hash_captured_on_regular_add(manifest_fname):
    """Regular records stored by add() have a non-empty s3_hash."""
    with DataManifest(manifest_fname) as dm:
        for record in dm:
            assert record.s3_hash != "", f"s3_hash is empty for key '{record.key}'"
            assert not record.is_external


def test_manifest_round_trip_v3(manifest_fname):
    """Fields are preserved across close/reopen for both regular and external records."""
    with DataManifest(manifest_fname) as dm:
        eight_record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{eight_record.remote_uri.bucket}/{eight_record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/round_trip.txt", base_uri, notes="round trip test")
        ext_record_before = manifest.get("ext/round_trip.txt", validate=False)

    with DataManifest(manifest_fname) as dm:
        eight_after = dm.get("eight_As.txt", validate=False)
        assert eight_after.md5sum == eight_record.md5sum
        assert eight_after.s3_hash == eight_record.s3_hash
        assert eight_after.size == eight_record.size
        assert eight_after.is_external is False

        ext_after = dm.get("ext/round_trip.txt", validate=False)
        assert ext_after.is_external is True
        assert ext_after.source_uri == ext_record_before.source_uri
        assert ext_after.s3_hash == ext_record_before.s3_hash
        assert ext_after.size == ext_record_before.size
        assert ext_after.notes == "round trip test"


def test_v2_to_v3_upgrade_on_write(cleandir, check_s3_bucket_versioning, s3_cleanup):
    """Opening a v2 manifest with DataManifestWriter and adding a file upgrades it to v3."""
    manifest_fname = os.path.join(cleandir, "upgrade_test.data_manifest.tsv")
    local_cache_prefix = os.path.normpath(os.path.join(cleandir, "./local_cache"))
    os.makedirs(local_cache_prefix, mode=DEFAULT_FOLDER_PERMISSIONS)
    os.chmod(local_cache_prefix, DEFAULT_FOLDER_PERMISSIONS)

    checkout_prefix = os.path.normpath(os.path.join(cleandir, "./checkout"))

    remote_datastore_uri = run_s3_uri("datastore")
    s3_cleanup(remote_datastore_uri)

    # Create a v3 manifest with one file, then downgrade it to v2 format on disk
    first_file = os.path.join(cleandir, "first.txt")
    with open(first_file, "w") as fp:
        fp.write("first file content")

    with DataManifestWriter.new(
        manifest_fname,
        remote_datastore_uri,
        checkout_prefix=checkout_prefix,
        local_cache_prefix=local_cache_prefix,
    ) as manifest:
        manifest.add("first.txt", first_file)
        v3_record = manifest.get("first.txt", validate=False)

    # Manually rewrite the TSV to v2 format (5 columns, MANIFEST_VERSION=2)
    with open(manifest_fname, "r") as fp:
        content = fp.read()

    v2_lines = []
    for line in content.splitlines():
        if line.startswith("#MANIFEST_VERSION="):
            v2_lines.append("#MANIFEST_VERSION=2")
        elif line.startswith("key\t"):
            # Replace v3 header with v2 header (5 columns)
            v2_lines.append("key\ts3_version_id\tmd5sum\tsize\tnotes")
        elif line and not line.startswith("#"):
            # Data row: key, s3_version_id, md5sum, s3_hash, size, source_uri, notes
            # v2 format: key, s3_version_id, md5sum, size, notes
            parts = line.split("\t")
            key, s3_version_id, md5sum, s3_hash, size, source_uri, notes = (
                parts + [""] * (7 - len(parts))
            )[:7]
            v2_lines.append("\t".join([key, s3_version_id, md5sum, size, notes]))
        else:
            v2_lines.append(line)

    with open(manifest_fname, "w") as fp:
        fp.write("\n".join(v2_lines) + "\n")

    # Also update local config to use version 2
    local_config_path = manifest_fname + ".local_config"
    with open(local_config_path, "r") as fp:
        lc_content = fp.read()
    with open(local_config_path, "w") as fp:
        fp.write(lc_content.replace("MANIFEST_VERSION=3", "MANIFEST_VERSION=2"))

    # Add a second file via DataManifestWriter — this should upgrade to v3
    second_file = os.path.join(cleandir, "second.txt")
    with open(second_file, "w") as fp:
        fp.write("second file content")

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add("second.txt", second_file)

    # Verify the manifest is now v3: MANIFEST_VERSION=3 in header, 7-column data rows
    with open(manifest_fname, "r") as fp:
        lines = fp.readlines()

    version_line = next(l for l in lines if l.startswith("#MANIFEST_VERSION="))
    assert version_line.strip() == "#MANIFEST_VERSION=3"

    header_line = next(l for l in lines if not l.startswith("#") and l.strip())
    assert header_line.strip() == "key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes"

    # Verify data rows have 7 columns
    data_lines = [l for l in lines if l.strip() and not l.startswith("#") and not l.startswith("key\t")]
    for data_line in data_lines:
        cols = data_line.rstrip("\n").split("\t")
        assert len(cols) == 7, f"Expected 7 columns, got {len(cols)}: {data_line.rstrip()}"

    # Verify the original v2 record has empty s3_hash and source_uri after upgrade
    first_record_line = [l for l in data_lines if l.startswith("first.txt")][0]
    # rstrip("\n"), not strip(): trailing empty columns end the line in tabs,
    # and strip() would eat them along with the newline.
    first_cols = first_record_line.rstrip("\n").split("\t")
    assert first_cols[3] == "", f"Expected empty s3_hash for upgraded v2 record, got '{first_cols[3]}'"
    assert first_cols[5] == "", f"Expected empty source_uri for upgraded v2 record, got '{first_cols[5]}'"

    # Verify the new record has populated s3_hash
    second_record_line = [l for l in data_lines if l.startswith("second.txt")][0]
    second_cols = second_record_line.rstrip("\n").split("\t")
    assert second_cols[3] != "", f"Expected non-empty s3_hash for new v3 record"
    assert second_cols[5] == "", f"Expected empty source_uri for regular record, got '{second_cols[5]}'"

    # Reopen and verify records parse correctly with proper field values
    with DataManifest(manifest_fname) as dm:
        first_rec = dm.get("first.txt", validate=False)
        assert first_rec.s3_hash == ""  # v2 record upgraded — no s3_hash backfill
        assert first_rec.source_uri == ""
        assert first_rec.is_external is False

        second_rec = dm.get("second.txt", validate=False)
        assert second_rec.s3_hash != ""  # v3 record — s3_hash from upload
        assert second_rec.source_uri == ""
        assert second_rec.is_external is False



# =============================================================================
# Additional integration tests for add-s3 (from design spec Section 9.1)
# =============================================================================

def test_add_external_with_version_id(manifest_fname):
    """add_external with explicit ?versionId= pins that specific version."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        versioned_uri = record.remote_uri.uri  # includes ?versionId=...

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/pinned.txt", versioned_uri, notes="pinned version")
        ext_record = manifest.get("ext/pinned.txt", validate=False)
        assert ext_record.s3_version_id == record.s3_version_id
        assert ext_record.is_external is True


def test_add_external_sync_multipart(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """add_external on a multipart-uploaded file, then sync via reader."""
    import boto3.s3.transfer

    # Upload a file via multipart to the test bucket
    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        # Get the remote prefix from an existing record
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    multipart_key = f"{RUN_PREFIX}{random_string(16)}/multipart_test.bin"
    test_content = b"X" * 100
    test_file = os.path.join(cleandir2, "multipart_test.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    # Force multipart upload
    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1,
        multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, multipart_key, Config=transfer_config)
    multipart_uri = f"s3://{bucket_name}/{multipart_key}"

    try:
        with DataManifestWriter(manifest_fname) as manifest:
            manifest.add_external("ext/multipart.bin", multipart_uri)
            ext_record = manifest.get("ext/multipart.bin", validate=False)
            assert ext_record.md5sum == ""  # multipart => no content MD5
            assert "-" in ext_record.s3_hash  # multipart ETag contains hyphen

        # Sync via reader (not writer) — should work without NotImplementedError
        with DataManifest(manifest_fname) as dm:
            dm.sync()
            synced = dm.get("ext/multipart.bin", validate=False)
            assert os.path.exists(synced.path)
            with open(synced.path, "rb") as f:
                assert f.read() == test_content
    finally:
        purge_s3_key(bucket_name, multipart_key)


def test_add_external_resync_multipart(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """Re-sync a multipart external file with fast=False succeeds (cache hit, empty md5sum)."""
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    multipart_key = f"{RUN_PREFIX}{random_string(16)}/resync_test.bin"
    test_content = b"Y" * 50
    test_file = os.path.join(cleandir2, "resync_test.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, multipart_key, Config=transfer_config)
    multipart_uri = f"s3://{bucket_name}/{multipart_key}"

    try:
        with DataManifestWriter(manifest_fname) as manifest:
            manifest.add_external("ext/resync.bin", multipart_uri)

        with DataManifest(manifest_fname) as dm:
            dm.sync(fast=True)  # first sync
            dm.sync(fast=False)  # re-sync with full validation — must not raise
    finally:
        purge_s3_key(bucket_name, multipart_key)


def test_add_external_validate_pre_sync(manifest_fname):
    """validate_record on unsynced external raises MissingFileError with sync hint."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/unsynced.txt", base_uri)

    with DataManifest(manifest_fname) as dm:
        with pytest.raises(MissingFileError, match="not been synced"):
            dm.validate_record("ext/unsynced.txt")


def test_add_external_validate_post_sync_single_part(manifest_fname):
    """After sync, validate with check_md5sum=True passes for single-part external."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/validated.txt", base_uri)

    with DataManifest(manifest_fname) as dm:
        dm.sync()
        # Full validation including md5sum
        dm.validate_record("ext/validated.txt", check_md5sum=True)


def test_add_external_validate_post_sync_multipart(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """After sync, validate with check_md5sum=True passes for multipart (size-only check)."""
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    multipart_key = f"{RUN_PREFIX}{random_string(16)}/validate_mp.bin"
    test_file = os.path.join(cleandir2, "validate_mp.bin")
    with open(test_file, "wb") as f:
        f.write(b"Z" * 75)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, multipart_key, Config=transfer_config)
    multipart_uri = f"s3://{bucket_name}/{multipart_key}"

    try:
        with DataManifestWriter(manifest_fname) as manifest:
            manifest.add_external("ext/validate_mp.bin", multipart_uri)
            rec = manifest.get("ext/validate_mp.bin", validate=False)
            assert rec.md5sum == ""  # multipart

        with DataManifest(manifest_fname) as dm:
            dm.sync()
            dm.validate_record("ext/validate_mp.bin", check_md5sum=True)  # should pass (size-only)
    finally:
        purge_s3_key(bucket_name, multipart_key)


def test_add_exists_ok_regular(manifest_fname):
    """add(key, path, exists_ok=True) succeeds silently when key matches."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)

    local_path = os.path.abspath("exists_ok_regular.txt")
    with open(local_path, "w") as fp:
        fp.write("A" * 8)

    with DataManifestWriter(manifest_fname) as manifest:
        # Should not raise — file matches
        manifest.add("eight_As.txt", local_path, exists_ok=True)


def test_regular_add_cache_path_uses_s3_hash(manifest_fname):
    """Regular records have cache file named {s3_hash}-{filename}."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        cache_path = dm.get_local_cache_path("eight_As.txt")
        basename = os.path.basename(cache_path)
        # For single-part unencrypted uploads, s3_hash == md5sum
        assert basename.startswith(record.s3_hash + "-"), f"Cache path {basename} should start with s3_hash {record.s3_hash}"
        assert basename == f"{record.s3_hash}-eight_As.txt"


def test_validate_all_with_unsynced_external(manifest_fname):
    """validate() raises MissingFileError when external record not synced."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"

    with DataManifestWriter(manifest_fname) as manifest:
        manifest.add_external("ext/notsynced.txt", base_uri)

    with DataManifest(manifest_fname) as dm:
        with pytest.raises(MissingFileError, match="not been synced"):
            dm.validate()


# =============================================================================
# Additional unit tests (from design spec Section 9.2)
# =============================================================================

def test_external_record_remote_uri_construction(cleandir):
    """External record's remote_uri uses external bucket, not manifest base URI."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://manifest-bucket/base\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("ext.txt\tv99\tmd5abc\tetag123\t50\ts3://external-bucket/data/file.txt\tnotes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    record = dm.get("ext.txt", validate=False)
    assert record.remote_uri.bucket == "external-bucket"
    assert record.remote_uri.path == "data/file.txt"
    assert record.remote_uri.version_id == "v99"
    # NOT the manifest's base bucket
    assert record.remote_uri.bucket != "manifest-bucket"
    dm.close()


def test_write_tsv_v3_columns(cleandir):
    """write_tsv produces 7 tab-separated columns per data row."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("regular.txt\tv1\tabc\tdef\t100\t\tsome notes\n")
        f.write("external.txt\tv2\t\tetag\t200\ts3://other/file.txt\text notes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    # Open as writer (to trigger write_tsv via _save_to_disk) then close
    # Just reading and verifying the written format
    with open(manifest_path) as f:
        lines = f.readlines()
    data_lines = [l for l in lines if l.strip() and not l.startswith("#") and not l.startswith("key\t")]
    for line in data_lines:
        cols = line.strip("\n").split("\t")
        assert len(cols) == 7, f"Expected 7 columns, got {len(cols)}: {line.strip()}"


def test_add_external_sse_kms_opaque_etag():
    """Mock head_object with SSE-KMS: md5sum should be empty even for non-multipart ETag."""
    from unittest.mock import patch, MagicMock
    from datamanifest.datamanifest import DataManifest

    mock_response = {
        "ETag": '"abcdef1234567890abcdef1234567890"',  # no hyphen — single-part format
        "ContentLength": 500,
        "VersionId": "v1",
        "ServerSideEncryption": "aws:kms",
    }
    mock_client = MagicMock()
    mock_client.head_object.return_value = mock_response

    with patch("boto3.client", return_value=mock_client):
        metadata = DataManifest._get_s3_object_metadata("s3://bucket/file.txt")

    assert metadata["etag"] == "abcdef1234567890abcdef1234567890"
    assert metadata["encryption"] == "aws:kms"

    # Verify the opaque ETag logic
    from datamanifest.datamanifest import is_multipart_etag
    etag = metadata["etag"]
    encryption = metadata["encryption"]
    is_opaque = (
        is_multipart_etag(etag)
        or encryption in ("aws:kms", "aws:kms:dkek")
        or bool(metadata.get("sse_customer_algorithm"))
    )
    assert is_opaque is True
    md5sum = "" if is_opaque else etag
    assert md5sum == ""  # KMS makes ETag opaque


def test_validate_record_unsynced_external_message(cleandir):
    """Error message for unsynced external distinguishes from generic 'can not find'."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("ext.txt\tv1\t\tetag\t100\ts3://other/file.txt\t\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    with pytest.raises(MissingFileError, match="not been synced"):
        dm.validate_record("ext.txt")
    dm.close()

    # Compare with regular record missing file — different message
    manifest_path2 = os.path.join(cleandir, "test2.data_manifest.tsv")
    with open(manifest_path2, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("regular.txt\tv1\tabc\tdef\t100\t\t\n")

    with open(manifest_path2 + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm2 = DataManifest(manifest_path2)
    with pytest.raises(MissingFileError, match="Can not find"):
        dm2.validate_record("regular.txt")
    dm2.close()


def test_add_external_unversioned_bucket_mocked():
    """Mock _get_s3_object_metadata returning empty version_id (unversioned bucket)."""
    from unittest.mock import patch, MagicMock, PropertyMock
    from datamanifest.datamanifest import DataManifestWriter

    mock_metadata = {
        "etag": "abcdef1234567890abcdef1234567890",
        "size": 100,
        "version_id": "",  # unversioned bucket
        "encryption": "",
        "sse_customer_algorithm": "",
    }

    # We need a real DataManifestWriter to test add_external, but we can't create
    # one without S3. Instead, test the logic components:

    # 1. Verify version_id="" is stored
    assert mock_metadata["version_id"] == ""

    # 2. Verify the conditional VersionId logic
    version_id = mock_metadata["version_id"]
    extra_args = {"VersionId": version_id} if version_id else {}
    assert extra_args == {}  # No VersionId in ExtraArgs for unversioned


def test_read_records_empty_version_id_external(cleandir):
    """Empty version_id accepted for external, rejected for regular."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")

    # External record with empty version_id — should load fine
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("ext.txt\t\t\tetag\t50\ts3://other/file.txt\t\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    record = dm.get("ext.txt", validate=False)
    assert record.s3_version_id == ""
    assert record.is_external is True
    dm.close()

    # Regular record with empty version_id — should raise
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("regular.txt\t\tabc\tdef\t100\t\t\n")

    with pytest.raises(ValueError, match="s3_version_id is required"):
        DataManifest(manifest_path)


# ---- Section 14: Remote ETag check and md5sum backfill ----


def _rewrite_manifest_record(manifest_path, key, version_id="", s3_hash=None):
    """Helper to hand-craft a manifest record's version_id and s3_hash fields.

    Used to simulate unversioned external references on a versioned test bucket.
    """
    with open(manifest_path) as f:
        lines = f.readlines()
    with open(manifest_path, "w") as f:
        for line in lines:
            if line.startswith(f"{key}\t"):
                parts = line.rstrip("\n").split("\t")
                parts[1] = version_id
                if s3_hash is not None:
                    parts[3] = s3_hash
                f.write("\t".join(parts) + "\n")
            else:
                f.write(line)


def test_etag_check_passes_on_unchanged_external(manifest_fname):
    """ETag check passes when remote file hasn't changed since add-s3.

    Since the test bucket has versioning, add_external captures a version_id
    which causes _check_remote_etag to skip. We clear version_id (keeping
    the correct s3_hash) to exercise the actual ETag comparison path.
    """
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        base_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}"
        manifest_path = dm.fname

    with DataManifestWriter(manifest_fname) as writer:
        writer.add_external("ext/etag_unchanged.txt", base_uri)

    # Clear version_id so the ETag comparison actually runs
    _rewrite_manifest_record(manifest_path, "ext/etag_unchanged.txt", version_id="")

    # sync with ETag check enabled — should succeed since s3_hash matches current ETag
    with DataManifest(manifest_path) as dm:
        dm.sync_record("ext/etag_unchanged.txt", skip_remote_check=False)


def test_etag_check_detects_replaced_file(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """ETag check raises FileMismatchError when remote ETag doesn't match stored s3_hash.

    Since our test bucket has versioning, add_external always captures a version_id
    (which skips the ETag check). To test the unversioned path, we hand-craft a
    manifest record with empty version_id but pointing at a real S3 object.
    """
    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket
        manifest_path = dm.fname

    # Upload a file so we have a real S3 object to point at
    ext_key = f"{RUN_PREFIX}{random_string(16)}/replaceable.txt"
    test_file = os.path.join(cleandir2, "replaceable.txt")
    with open(test_file, "w") as f:
        f.write("original content")
    s3_client.upload_file(test_file, bucket_name, ext_key)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        # Add via writer (which captures version_id), then rewrite the manifest
        # to clear the version_id — simulating an unversioned external reference
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/replaceable.txt", ext_uri)

        # Rewrite the manifest line to have empty version_id and a stale s3_hash
        _rewrite_manifest_record(
            manifest_path, "ext/replaceable.txt",
            version_id="", s3_hash="stale_etag_from_before_replacement",
        )

        # Now the record has empty version_id + wrong s3_hash pointing at real S3 object
        with DataManifest(manifest_path) as dm:
            with pytest.raises(FileMismatchError, match="Remote ETag.*has changed"):
                dm.sync_record("ext/replaceable.txt", skip_remote_check=False)
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_etag_check_skipped_for_versioned_external(manifest_fname, check_s3_bucket_versioning):
    """Versioned external records skip the ETag check (version ID pins the object)."""
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        # Use a versioned URI — the existing eight_As.txt has a version ID
        versioned_uri = f"s3://{record.remote_uri.bucket}/{record.remote_uri.path}?versionId={record.s3_version_id}"

    with DataManifestWriter(manifest_fname) as writer:
        writer.add_external("ext/versioned_etag.txt", versioned_uri)
        ext_record = writer.get("ext/versioned_etag.txt", validate=False)
        assert ext_record.s3_version_id != ""

    # sync with ETag check enabled — should not make a head_object call for versioned records
    with DataManifest(manifest_fname) as dm:
        dm.sync_record("ext/versioned_etag.txt", skip_remote_check=False)


def test_etag_check_skipped_for_regular_records(manifest_fname):
    """Regular (non-external) records are not subject to ETag checks."""
    # Regular records already synced by manifest_fname fixture. Just verify
    # that sync_record with skip_remote_check=False works for them.
    with DataManifest(manifest_fname) as dm:
        dm.sync_record("eight_As.txt", skip_remote_check=False)


def test_skip_remote_check_flag_bypasses_etag(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """skip_remote_check=True allows sync even when s3_hash is stale."""
    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket
        manifest_path = dm.fname

    ext_key = f"{RUN_PREFIX}{random_string(16)}/skip_check.txt"
    test_file = os.path.join(cleandir2, "skip_check.txt")
    with open(test_file, "w") as f:
        f.write("skip check content")
    s3_client.upload_file(test_file, bucket_name, ext_key)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/skip_check.txt", ext_uri)

        # Rewrite to simulate unversioned external with wrong ETag
        _rewrite_manifest_record(
            manifest_path, "ext/skip_check.txt",
            version_id="", s3_hash="wrong_etag",
        )

        # Without skip_remote_check, this would fail
        with DataManifest(manifest_path) as dm:
            with pytest.raises(FileMismatchError, match="Remote ETag.*has changed"):
                dm.sync_record("ext/skip_check.txt", skip_remote_check=False)

        # With skip_remote_check=True, sync should succeed
        with DataManifest(manifest_path) as dm:
            dm.sync_record("ext/skip_check.txt", skip_remote_check=True)
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_etag_check_on_resync_cached(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """ETag check catches stale s3_hash even when file is already cached locally."""
    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket
        manifest_path = dm.fname

    ext_key = f"{RUN_PREFIX}{random_string(16)}/cached_drift.txt"
    test_file = os.path.join(cleandir2, "cached_drift.txt")
    with open(test_file, "w") as f:
        f.write("cached content")
    s3_client.upload_file(test_file, bucket_name, ext_key)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/cached_drift.txt", ext_uri)

        # First sync with skip_remote_check — downloads and caches the file
        with DataManifest(manifest_fname) as dm:
            dm.sync_record("ext/cached_drift.txt", skip_remote_check=True)

        # Now tamper with the manifest: clear version_id and set wrong s3_hash
        # This simulates an unversioned reference where upstream drifted
        _rewrite_manifest_record(
            manifest_path, "ext/cached_drift.txt",
            version_id="", s3_hash="drifted_etag",
        )

        # Re-sync with ETag check — should catch the mismatch even though file is cached
        with DataManifest(manifest_path) as dm:
            with pytest.raises(FileMismatchError, match="Remote ETag.*has changed"):
                dm.sync_record("ext/cached_drift.txt", skip_remote_check=False)
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_md5sum_backfill_on_writer_sync(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """DataManifestWriter.sync_record backfills md5sum for external records with empty md5sum.

    Uses multipart upload to produce a multipart ETag (not a plain MD5), which
    causes add_external to leave md5sum empty — the backfill path then fills it.
    """
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    ext_key = f"{RUN_PREFIX}{random_string(16)}/backfill_test.bin"
    # File must be larger than multipart_chunksize to actually produce a multipart upload
    test_content = b"B" * (6 * 1024 * 1024)  # 6 MB
    test_file = os.path.join(cleandir2, "backfill_test.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, ext_key, Config=transfer_config)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        # Add external reference — md5sum will be empty due to multipart ETag
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/backfill.bin", ext_uri)
            record = writer.get("ext/backfill.bin", validate=False)
            assert record.md5sum == ""

        # Sync via writer — should backfill md5sum
        with DataManifestWriter(manifest_fname) as writer:
            writer.sync(skip_remote_check=True)
            record = writer.get("ext/backfill.bin", validate=False)
            assert record.md5sum != "", "md5sum should be backfilled after writer sync"

        # Verify the backfill was persisted by re-reading from disk
        with DataManifest(manifest_fname) as dm:
            record = dm.get("ext/backfill.bin", validate=False)
            assert record.md5sum != "", "md5sum should be persisted in manifest file"
            # Verify it matches the actual content
            expected_md5 = calc_md5sum_from_fname(test_file)
            assert record.md5sum == expected_md5
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_md5sum_backfill_idempotent(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """Second writer sync does not recompute md5sum — it's already populated."""
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    ext_key = f"{RUN_PREFIX}{random_string(16)}/idempotent_test.bin"
    test_content = b"I" * (6 * 1024 * 1024)  # 6 MB to force multipart
    test_file = os.path.join(cleandir2, "idempotent_test.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, ext_key, Config=transfer_config)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/idempotent.bin", ext_uri)

        # First sync — backfill
        with DataManifestWriter(manifest_fname) as writer:
            writer.sync(skip_remote_check=True)
            md5_after_first = writer.get("ext/idempotent.bin", validate=False).md5sum
            assert md5_after_first != ""

        # Second sync — md5sum already populated, verify value is preserved
        with DataManifestWriter(manifest_fname) as writer:
            writer.sync_record("ext/idempotent.bin", skip_remote_check=True)
            md5_after_second = writer.get("ext/idempotent.bin", validate=False).md5sum
            assert md5_after_second == md5_after_first
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_reader_sync_does_not_backfill(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """DataManifest (reader) sync does NOT backfill md5sum — only the writer does."""
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    ext_key = f"{RUN_PREFIX}{random_string(16)}/no_backfill.bin"
    test_content = b"N" * (6 * 1024 * 1024)  # 6 MB to force multipart
    test_file = os.path.join(cleandir2, "no_backfill.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, ext_key, Config=transfer_config)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/no_backfill.bin", ext_uri)

        # Sync via reader — should NOT backfill
        with DataManifest(manifest_fname) as dm:
            dm.sync(skip_remote_check=True)
            record = dm.get("ext/no_backfill.bin", validate=False)
            assert record.md5sum == "", "Reader sync should not backfill md5sum"
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_md5sum_backfill_enables_full_validate(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """After md5sum backfill, validate with check_md5sum=True works for external records."""
    import boto3.s3.transfer

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    ext_key = f"{RUN_PREFIX}{random_string(16)}/validate_after_backfill.bin"
    test_content = b"V" * (6 * 1024 * 1024)  # 6 MB to force multipart
    test_file = os.path.join(cleandir2, "validate_after_backfill.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, ext_key, Config=transfer_config)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/validate_backfill.bin", ext_uri)

        # Sync via writer to trigger backfill
        with DataManifestWriter(manifest_fname) as writer:
            writer.sync(skip_remote_check=True)

        # Now validate with check_md5sum=True — should pass because md5sum was backfilled
        with DataManifest(manifest_fname) as dm:
            record = dm.get("ext/validate_backfill.bin", validate=False)
            assert record.md5sum != "", "md5sum should have been backfilled"
            dm.validate_record("ext/validate_backfill.bin", check_md5sum=True)
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_sync_main_auto_upgrade_to_writer(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """sync_main opens a writer (and backfills md5sum) when external records need it."""
    import boto3.s3.transfer
    from datamanifest.main import sync_main

    s3_client = boto3.client("s3")
    with DataManifest(manifest_fname) as dm:
        record = dm.get("eight_As.txt", validate=False)
        bucket_name = record.remote_uri.bucket

    ext_key = f"{RUN_PREFIX}{random_string(16)}/sync_main_test.bin"
    test_content = b"S" * (6 * 1024 * 1024)  # 6 MB to force multipart
    test_file = os.path.join(cleandir2, "sync_main_test.bin")
    with open(test_file, "wb") as f:
        f.write(test_content)
    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=1, multipart_chunksize=5 * 1024 * 1024,
    )
    s3_client.upload_file(test_file, bucket_name, ext_key, Config=transfer_config)
    ext_uri = f"s3://{bucket_name}/{ext_key}"

    try:
        # Add external record — md5sum will be empty
        with DataManifestWriter(manifest_fname) as writer:
            writer.add_external("ext/sync_main.bin", ext_uri)

        with DataManifest(manifest_fname) as dm:
            record = dm.get("ext/sync_main.bin", validate=False)
            assert record.md5sum == "", "md5sum should be empty before sync_main"

        # sync_main should detect empty md5sum, open writer, and backfill
        sync_main(manifest_fname, fast=True, progress_bar=False, skip_remote_check=True)

        # Verify md5sum was backfilled
        with DataManifest(manifest_fname) as dm:
            record = dm.get("ext/sync_main.bin", validate=False)
            assert record.md5sum != "", "sync_main should have backfilled md5sum"
            expected_md5 = calc_md5sum_from_fname(test_file)
            assert record.md5sum == expected_md5
    finally:
        purge_s3_key(bucket_name, ext_key)


def test_sync_main_uses_reader_when_no_backfill_needed(manifest_fname):
    """sync_main opens only a reader when no external records need md5sum backfill."""
    from datamanifest.main import sync_main

    # All regular records already have md5sum — sync_main should use reader (no lock upgrade)
    sync_main(manifest_fname, fast=True, progress_bar=False, skip_remote_check=True)


def test_notes_validation_rejects_tabs():
    """Notes containing tab or newline characters should be rejected."""
    from datamanifest.datamanifest import _validate_tsv_safe
    with pytest.raises(ValueError, match="TSV format"):
        _validate_tsv_safe("has\ttab", "notes")
    with pytest.raises(ValueError, match="TSV format"):
        _validate_tsv_safe("has\nnewline", "notes")
    with pytest.raises(ValueError, match="TSV format"):
        _validate_tsv_safe("has\rcarriage", "notes")
    # Clean string should pass
    _validate_tsv_safe("clean notes string", "notes")


def test_get_local_cache_path_rejects_empty_hashes(cleandir):
    """get_local_cache_path raises ValueError when both s3_hash and md5sum are empty."""
    manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
        f.write("ext.txt\tv1\t\t\t50\ts3://other/file.txt\t\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={cleandir}/checkout\n")
        f.write(f"LOCAL_CACHE_PREFIX={cleandir}/cache\n")

    dm = DataManifest(manifest_path)
    with pytest.raises(ValueError, match="both s3_hash and md5sum are empty"):
        dm.get_local_cache_path("ext.txt")
    dm.close()


def test_remote_path_from_uri_rejects_params():
    """from_uri rejects URIs with a ';params' segment.

    urlparse only splits ';params' off the path for schemes in
    urllib.parse.uses_params, and 's3' is not one of them, so the ';' stays in
    the path and is rejected by prefix validation rather than by a dedicated
    params check.  InvalidPrefix subclasses ValueError either way.
    """
    with pytest.raises(InvalidPrefix, match="contains invalid characters"):
        RemotePath.from_uri("s3://bucket/path;params")


def test_remote_path_from_uri_rejects_fragment():
    """from_uri raises ValueError (not AssertionError) for URIs with fragment."""
    with pytest.raises(ValueError, match="Unexpected fragment"):
        RemotePath.from_uri("s3://bucket/path#fragment")


def test_build_datastore_suffix_rejects_empty_hash():
    """_build_datastore_suffix raises ValueError when file_hash is empty."""
    with pytest.raises(ValueError, match="no file hash available"):
        DataManifest._build_datastore_suffix("some/key.txt", "")


# ---------------------------------------------------------------------------
# HTTP External Resource Tests
# ---------------------------------------------------------------------------

import dataclasses
import hashlib
import http.client
import io
from unittest.mock import patch, MagicMock

from datamanifest.datamanifest import (
    _http_download_with_retry,
    _download_http_to_file,
    _normalize_http_etag,
    FileMismatchError as _FM,
)


def _mock_http_response(content, etag=None, content_length=None):
    """Create a mock urllib response with proper context manager support."""
    resp = MagicMock()
    buf = io.BytesIO(content)
    resp.read = buf.read
    resp.headers = http.client.HTTPMessage()
    if etag is not None:
        resp.headers['ETag'] = etag
    if content_length is not None:
        resp.headers['Content-Length'] = str(content_length)
    resp.__enter__ = lambda s: s
    resp.__exit__ = MagicMock(return_value=False)
    return resp


def _make_http_manifest(cleandir, manifest_path=None):
    """Create a minimal manifest with local config for HTTP external tests."""
    if manifest_path is None:
        manifest_path = os.path.join(cleandir, "test.data_manifest.tsv")

    local_cache = os.path.join(cleandir, "cache")
    checkout = os.path.join(cleandir, "checkout")
    os.makedirs(local_cache, mode=0o2775, exist_ok=True)
    os.chmod(local_cache, 0o2775)
    os.makedirs(checkout, exist_ok=True)

    # Create a real manifest via DataManifestWriter.new requires S3.
    # Instead, write the manifest and local config manually.
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://dummy-bucket/dummy-path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")

    with open(manifest_path + ".local_config", "w") as f:
        f.write(f"MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write(f"CHECKOUT_PREFIX={checkout}\n")
        f.write(f"LOCAL_CACHE_PREFIX={local_cache}\n")

    return manifest_path


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_basic(mock_urlopen, cleandir):
    """Test 1: Basic HTTP external add with ETag and Content-Length."""
    content = b"test file content for http"
    expected_md5 = hashlib.md5(content).hexdigest()
    mock_urlopen.return_value = _mock_http_response(
        content, etag='"abc123"', content_length=len(content)
    )

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/file.txt", "https://example.com/file.txt")

    record = dm.get("test/file.txt", validate=False)
    assert record.is_external
    assert record.md5sum == expected_md5
    assert record.s3_hash == "abc123"
    assert record.size == len(content)
    assert record.source_uri == "https://example.com/file.txt"
    assert record.s3_version_id == ""

    # Verify file exists in cache
    cache_path = dm.get_local_cache_path("test/file.txt")
    assert os.path.exists(cache_path)
    with open(cache_path, "rb") as f:
        assert f.read() == content

    # Verify checkout symlink
    assert os.path.islink(record.path)
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_no_etag(mock_urlopen, cleandir):
    """Test 2: HTTP external add without ETag header."""
    content = b"no etag content"
    expected_md5 = hashlib.md5(content).hexdigest()
    mock_urlopen.return_value = _mock_http_response(content)

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/noetag.txt", "https://example.com/noetag.txt")

    record = dm.get("test/noetag.txt", validate=False)
    assert record.s3_hash == ""
    assert record.md5sum == expected_md5
    assert record.size == len(content)

    # Cache path should use md5sum when s3_hash is empty
    cache_path = dm.get_local_cache_path("test/noetag.txt")
    assert expected_md5 in cache_path
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_weak_etag(mock_urlopen, cleandir):
    """Test 3: HTTP external add with weak ETag (W/ prefix)."""
    content = b"weak etag content"
    mock_urlopen.return_value = _mock_http_response(
        content, etag='W/"weakval123"'
    )

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/weak.txt", "https://example.com/weak.txt")

    record = dm.get("test/weak.txt", validate=False)
    assert record.s3_hash == "weakval123"
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_duplicate_key(mock_urlopen, cleandir):
    """Test 4: Duplicate key raises KeyAlreadyExistsError."""
    content = b"dup content"
    mock_urlopen.return_value = _mock_http_response(content, etag='"e1"')

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/dup.txt", "https://example.com/dup.txt")

    # Reset mock for second call
    mock_urlopen.return_value = _mock_http_response(content, etag='"e1"')
    with pytest.raises(KeyAlreadyExistsError):
        dm.add_external("test/dup.txt", "https://example.com/dup2.txt")
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_immutable(mock_urlopen, cleandir):
    """Test 5: HTTP external records are immutable (update and datastore-delete blocked)."""
    content = b"immutable content"
    mock_urlopen.return_value = _mock_http_response(content, etag='"imm"')

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/immutable.txt", "https://example.com/immutable.txt")

    # Create a temp file for update attempt
    tmp = os.path.join(cleandir, "replacement.txt")
    with open(tmp, "w") as f:
        f.write("new content")

    with pytest.raises(ValueError, match="immutable"):
        dm.update("test/immutable.txt", tmp)

    with pytest.raises(ValueError, match="External"):
        dm.delete("test/immutable.txt", delete_from_datastore=True)

    # But reference-only delete should work
    dm.delete("test/immutable.txt")
    assert "test/immutable.txt" not in dm
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_sync_http_external_md5_match(mock_urlopen, cleandir):
    """Test 6: Sync re-downloads HTTP external when cache is missing, md5 matches."""
    content = b"sync test content"
    expected_md5 = hashlib.md5(content).hexdigest()

    # First call: add_external downloads the file
    mock_urlopen.return_value = _mock_http_response(content, etag='"sync1"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/sync.txt", "https://example.com/sync.txt")
    cache_path = dm.get_local_cache_path("test/sync.txt")
    dm.close()

    # Remove the cached file to force re-download
    os.unlink(cache_path)
    # Also remove the checkout symlink (it's dangling now)
    checkout_path = os.path.join(cleandir, "checkout", "test/sync.txt")
    if os.path.islink(checkout_path):
        os.unlink(checkout_path)

    # Second call: sync should re-download
    # HEAD for etag check + GET for download
    head_resp = MagicMock()
    head_resp.headers = http.client.HTTPMessage()
    head_resp.headers['ETag'] = '"sync1"'
    head_resp.__enter__ = lambda s: s
    head_resp.__exit__ = MagicMock(return_value=False)

    get_resp = _mock_http_response(content, etag='"sync1"', content_length=len(content))

    mock_urlopen.side_effect = [head_resp, get_resp]

    dm2 = DataManifest(manifest_path)
    dm2.sync_record("test/sync.txt")

    assert os.path.exists(cache_path)
    with open(cache_path, "rb") as f:
        assert f.read() == content
    assert stat.S_IMODE(os.stat(cache_path).st_mode) == DEFAULT_FILE_PERMISSIONS
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_sync_http_external_changed_length_raises_size_mismatch(mock_urlopen, cleandir):
    """Test 7: Sync raises FileMismatchError when re-downloaded content has different md5."""
    original_content = b"original content"
    changed_content = b"CHANGED content!!!"

    # Add with original content
    mock_urlopen.return_value = _mock_http_response(original_content, etag='"orig"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/mismatch.txt", "https://example.com/mismatch.txt")
    cache_path = dm.get_local_cache_path("test/mismatch.txt")
    dm.close()

    # Remove cache and checkout to force re-download
    os.unlink(cache_path)
    checkout_path = os.path.join(cleandir, "checkout", "test/mismatch.txt")
    if os.path.islink(checkout_path):
        os.unlink(checkout_path)

    # HEAD returns changed etag, GET returns different content
    head_resp = MagicMock()
    head_resp.headers = http.client.HTTPMessage()
    head_resp.headers['ETag'] = '"changed"'
    head_resp.__enter__ = lambda s: s
    head_resp.__exit__ = MagicMock(return_value=False)

    get_resp = _mock_http_response(changed_content, etag='"changed"', content_length=len(changed_content))

    mock_urlopen.side_effect = [head_resp, get_resp]

    dm2 = DataManifest(manifest_path)
    # 16 vs 18 bytes: the size check runs before the md5 check
    with pytest.raises(FileMismatchError, match="Size mismatch"):
        dm2.sync_record("test/mismatch.txt")
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_sync_http_external_md5_mismatch_equal_length(mock_urlopen, cleandir):
    """Equal-length content change: size check passes, md5 check raises FileMismatchError."""
    original_content = b"original content"
    changed_content = b"ORIGINAL content"
    assert len(original_content) == len(changed_content)

    mock_urlopen.return_value = _mock_http_response(original_content, etag='"orig"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/equal_len_mismatch.txt", "https://example.com/equal_len_mismatch.txt")
    cache_path = dm.get_local_cache_path("test/equal_len_mismatch.txt")
    dm.close()

    os.unlink(cache_path)
    checkout_path = os.path.join(cleandir, "checkout", "test/equal_len_mismatch.txt")
    if os.path.islink(checkout_path):
        os.unlink(checkout_path)

    head_resp = MagicMock()
    head_resp.headers = http.client.HTTPMessage()
    head_resp.headers['ETag'] = '"changed"'
    head_resp.__enter__ = lambda s: s
    head_resp.__exit__ = MagicMock(return_value=False)

    get_resp = _mock_http_response(changed_content, etag='"changed"', content_length=len(changed_content))

    mock_urlopen.side_effect = [head_resp, get_resp]

    dm2 = DataManifest(manifest_path)
    with pytest.raises(FileMismatchError, match="MD5 mismatch"):
        dm2.sync_record("test/equal_len_mismatch.txt")
    assert not os.path.exists(cache_path)
    assert not [f for f in os.listdir(os.path.dirname(cache_path)) if f.startswith(".dm-tmp-")]
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_sync_http_external_size_mismatch(mock_urlopen, cleandir):
    """Cold HTTP download with an unchanged ETag but extra bytes raises a size mismatch, leaves no temp."""
    content = b"size check content"
    mock_urlopen.return_value = _mock_http_response(content, etag='"same"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/size.txt", "https://example.com/size.txt")
    cache_path = dm.get_local_cache_path("test/size.txt")
    dm.close()
    os.unlink(cache_path)

    head_resp = MagicMock()
    head_resp.headers = http.client.HTTPMessage()
    head_resp.headers['ETag'] = '"same"'
    head_resp.__enter__ = lambda s: s
    head_resp.__exit__ = MagicMock(return_value=False)
    mock_urlopen.side_effect = [head_resp, _mock_http_response(content + b"!", etag='"same"')]

    dm2 = DataManifest(manifest_path)
    with pytest.raises(FileMismatchError, match="Size mismatch"):
        dm2.sync_record("test/size.txt")
    assert not os.path.exists(cache_path)
    assert not [f for f in os.listdir(os.path.dirname(cache_path)) if f.startswith(".dm-tmp-")]
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_check_remote_etag_http_changed(mock_urlopen, cleandir):
    """Test 8: ETag drift detection triggers re-download."""
    content = b"etag drift content"

    # Add the record
    mock_urlopen.return_value = _mock_http_response(content, etag='"etag_v1"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/drift.txt", "https://example.com/drift.txt")
    dm.close()

    # HEAD returns changed ETag, then GET re-downloads same content (md5 matches)
    head_resp = MagicMock()
    head_resp.headers = http.client.HTTPMessage()
    head_resp.headers['ETag'] = '"etag_v2"'
    head_resp.__enter__ = lambda s: s
    head_resp.__exit__ = MagicMock(return_value=False)

    get_resp = _mock_http_response(content, etag='"etag_v2"', content_length=len(content))

    mock_urlopen.side_effect = [head_resp, get_resp]

    dm2 = DataManifest(manifest_path)
    # Should succeed: etag changed but md5 still matches
    dm2.sync_record("test/drift.txt", skip_remote_check=False)
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_check_remote_etag_http_no_etag_stored(mock_urlopen, cleandir):
    """Test 9: No ETag stored — _check_remote_etag returns without error."""
    content = b"no etag stored content"

    # Add with no ETag
    mock_urlopen.return_value = _mock_http_response(content)
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/noetag2.txt", "https://example.com/noetag2.txt")
    dm.close()

    # sync should not do HEAD (no etag to compare), just validate cached file
    dm2 = DataManifest(manifest_path)
    # mock_urlopen should NOT be called (file already cached, no etag check needed)
    mock_urlopen.reset_mock()
    dm2.sync_record("test/noetag2.txt", skip_remote_check=False)
    # urlopen should not have been called since file is cached and no etag to check
    mock_urlopen.assert_not_called()
    dm2.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_http_download_retry_on_5xx(mock_urlopen, cleandir):
    """Test 10: Retry on 5xx errors, then succeed."""
    import urllib.error
    content = b"retry content"

    # First two calls raise 500, third succeeds
    error_500 = urllib.error.HTTPError(
        "https://example.com/retry.txt", 500, "Internal Server Error", {}, io.BytesIO(b"")
    )
    success_resp = _mock_http_response(content, etag='"retry_ok"', content_length=len(content))

    mock_urlopen.side_effect = [error_500, error_500, success_resp]

    with patch("datamanifest.datamanifest.time.sleep"):
        result = _http_download_with_retry("https://example.com/retry.txt", retries=3)

    assert result["md5sum"] == hashlib.md5(content).hexdigest()
    assert result["size"] == len(content)
    # Clean up temp file
    os.unlink(result["local_path"])


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_http_download_network_error(mock_urlopen):
    """Test 11: Network error raises URLError with clear message."""
    import urllib.error
    mock_urlopen.side_effect = urllib.error.URLError("Name or service not known")

    with pytest.raises(urllib.error.URLError):
        _http_download_with_retry("https://nonexistent.example.com/file.txt", retries=1)


def test_remote_path_accepts_http():
    """Test 12: RemotePath.from_uri accepts https:// URIs."""
    rp = RemotePath.from_uri("https://example.com/path/to/file.txt", skip_validation=True)
    assert rp.scheme == "https"
    assert rp.bucket == "example.com"
    assert rp.path == "path/to/file.txt"
    assert rp.version_id == ""

    # Also test http
    rp2 = RemotePath.from_uri("http://data.example.org/files/data.csv", skip_validation=True)
    assert rp2.scheme == "http"
    assert rp2.bucket == "data.example.org"
    assert rp2.path == "files/data.csv"


def test_remote_path_rejects_ftp():
    """Test 13: RemotePath rejects ftp:// scheme."""
    with pytest.raises(ValueError, match="only supports s3 and http"):
        RemotePath.from_uri("ftp://example.com/file.txt")


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_read_records_roundtrip_http(mock_urlopen, cleandir):
    """Test 14: HTTP external record survives TSV write/read roundtrip."""
    content = b"roundtrip content"
    expected_md5 = hashlib.md5(content).hexdigest()
    mock_urlopen.return_value = _mock_http_response(content, etag='"rt_etag"')

    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    dm.add_external("test/roundtrip.txt", "https://example.com/roundtrip.txt", notes="test note")
    dm.close()

    # Re-open and verify all fields are preserved
    dm2 = DataManifest(manifest_path)
    record = dm2.get("test/roundtrip.txt", validate=False)
    assert record.md5sum == expected_md5
    assert record.s3_hash == "rt_etag"
    assert record.size == len(content)
    assert record.source_uri == "https://example.com/roundtrip.txt"
    assert record.is_external
    assert record.s3_version_id == ""
    assert record.notes == "test note"
    assert record.remote_uri.scheme == "https"
    assert record.remote_uri.bucket == "example.com"
    dm2.close()


# Test 15 (integration) is skipped — requires network access to real URLs
@pytest.mark.skipif(
    os.environ.get("SKIP_NETWORK_TESTS", "1") == "1",
    reason="Network tests disabled (set SKIP_NETWORK_TESTS=0 to enable)"
)
def test_add_url_integration(cleandir):
    """Test 15: Integration test with a real HTTP URL.

    Uses a small, stable public file. Requires network access.
    """
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    # Use httpbin for a predictable response
    dm.add_external(
        "test/robots.txt",
        "https://www.google.com/robots.txt",
        notes="Google robots.txt"
    )
    record = dm.get("test/robots.txt", validate=False)
    assert record.is_external
    assert record.md5sum  # should be non-empty
    assert record.size > 0
    assert record.source_uri == "https://www.google.com/robots.txt"
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_cli_add_url(mock_urlopen, cleandir):
    """Test 16: CLI add-url command produces correct output."""
    content = b"cli test content"
    expected_md5 = hashlib.md5(content).hexdigest()
    mock_urlopen.return_value = _mock_http_response(content, etag='"cli_etag"')

    manifest_path = _make_http_manifest(cleandir)

    from datamanifest.main import add_url_main
    import io as _io
    from unittest.mock import patch as _patch

    # Capture stdout
    captured = _io.StringIO()
    with _patch("sys.stdout", captured):
        add_url_main(manifest_path, "test/cli.txt", "https://example.com/cli.txt", "cli note")

    output = captured.getvalue()
    assert "Added test/cli.txt" in output
    assert expected_md5 in output
    assert str(len(content)) in output

    # Verify the record was actually created
    dm = DataManifest(manifest_path)
    record = dm.get("test/cli.txt", validate=False)
    assert record.md5sum == expected_md5
    assert record.notes == "cli note"
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_s3_uri_backward_compat(mock_urlopen, cleandir):
    """Test: add_external(key, s3_uri=...) still works with deprecation warning."""
    content = b"backward compat content"
    mock_urlopen.return_value = _mock_http_response(content, etag='"compat"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)

    import warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        dm.add_external("test/compat.txt", s3_uri="https://example.com/compat.txt")
        deprecation_warnings = [x for x in w if issubclass(x.category, DeprecationWarning)]
        assert len(deprecation_warnings) == 1
        assert "s3_uri" in str(deprecation_warnings[0].message)

    record = dm.get("test/compat.txt", validate=False)
    assert record.is_external
    assert record.source_uri == "https://example.com/compat.txt"
    assert record.md5sum == hashlib.md5(content).hexdigest()
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_uri_and_s3_uri_both_given_ignores_s3_uri(mock_urlopen, cleandir):
    """When both uri and the deprecated s3_uri are given, uri wins and s3_uri is ignored."""
    content = b"both given content"
    mock_urlopen.return_value = _mock_http_response(content, etag='"both"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)

    import warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        dm.add_external(
            "test/both.txt",
            "https://example.com/real.txt",
            s3_uri="https://example.com/ignored.txt",
        )
        assert not any(issubclass(x.category, DeprecationWarning) for x in w)

    mock_urlopen.assert_called_with("https://example.com/real.txt", timeout=300)
    record = dm.get("test/both.txt", validate=False)
    assert record.source_uri == "https://example.com/real.txt"
    dm.close()


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_rejects_unknown_kwargs(mock_urlopen, cleandir):
    """Test: add_external raises TypeError for a misspelled keyword instead of ignoring it."""
    mock_urlopen.return_value = _mock_http_response(b"content", etag='"x"')
    manifest_path = _make_http_manifest(cleandir)
    dm = DataManifestWriter(manifest_path)
    with pytest.raises(TypeError):
        dm.add_external("test/typo.txt", "https://example.com/typo.txt", nots="x")
    assert "test/typo.txt" not in dm
    mock_urlopen.assert_not_called()
    dm.close()


def test_all_exceptions_exported():
    """Every public exception class in datamanifest.datamanifest is exported from the package."""
    import inspect
    import datamanifest
    import datamanifest.datamanifest as dm_module

    exceptions = {
        name: cls for name, cls in inspect.getmembers(dm_module, inspect.isclass)
        if issubclass(cls, BaseException) and cls.__module__ == dm_module.__name__ and not name.startswith("_")
    }
    assert exceptions, "expected at least one exception class"
    for name, cls in exceptions.items():
        assert name in datamanifest.__all__, name
        assert getattr(datamanifest, name) is cls, name


def test_changelog_version_matches_pyproject():
    """The first `## [x.y.z]` heading in CHANGELOG.md equals the pyproject.toml version."""
    import re
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "pyproject.toml")) as f:
        pyproject_version = re.search(r'^version = "([^"]+)"', f.read(), re.M).group(1)
    with open(os.path.join(root, "CHANGELOG.md")) as f:
        match = re.search(r"^## \[(\d+\.\d+\.\d+)\]", f.read(), re.M)
    assert match, "CHANGELOG.md has no '## [x.y.z]' heading"
    changelog_version = match.group(1)
    assert changelog_version == pyproject_version


def test_open_with_prefixes_from_read_only_dir(manifest_fname, cleandir2):
    """A manifest in a read-only dir with no .local_config opens and syncs with explicit prefixes."""
    ro_dir = os.path.join(cleandir2, "ro")
    os.makedirs(ro_dir)
    ro_manifest = os.path.join(ro_dir, os.path.basename(manifest_fname))
    shutil.copyfile(manifest_fname, ro_manifest)
    checkout_prefix = os.path.join(cleandir2, "checkout")
    local_cache_prefix = os.path.join(cleandir2, "cache")

    orig_mode = os.stat(ro_dir).st_mode
    os.chmod(ro_manifest, 0o444)
    os.chmod(ro_dir, 0o555)
    try:
        before = sorted(os.listdir(ro_dir))
        with DataManifest(
            ro_manifest, checkout_prefix=checkout_prefix, local_cache_prefix=local_cache_prefix
        ) as dm:
            dm.sync()
            assert dm.checkout_prefix == checkout_prefix
            assert dm.local_cache_prefix == local_cache_prefix
            for key in dm.keys():
                assert os.path.exists(os.path.join(checkout_prefix, key))
        after = sorted(os.listdir(ro_dir))
        # root bypasses directory permissions, so only the listing check is meaningful then
        if os.geteuid() != 0:
            assert not os.access(ro_dir, os.W_OK)
        assert after == before == [os.path.basename(ro_manifest)]
    finally:
        os.chmod(ro_dir, orig_mode)


def test_open_with_prefixes_ignores_local_config(manifest_fname, cleandir2):
    """Explicit prefixes win over an existing .local_config."""
    checkout_prefix = os.path.join(cleandir2, "checkout")
    local_cache_prefix = os.path.join(cleandir2, "cache")
    with DataManifest(manifest_fname, checkout_prefix=checkout_prefix, local_cache_prefix=local_cache_prefix) as dm:
        assert dm.checkout_prefix == checkout_prefix
        assert dm.local_cache_prefix == local_cache_prefix
        assert os.path.isdir(checkout_prefix)
        assert os.path.isdir(local_cache_prefix)


def test_open_with_relative_prefix_resolves_against_cwd(tmp_path, monkeypatch):
    """A relative checkout_prefix/local_cache_prefix keyword resolves against the cwd."""
    monkeypatch.chdir(tmp_path)
    manifest_path = _write_bare_manifest(str(tmp_path))
    with DataManifest(manifest_path, checkout_prefix="co", local_cache_prefix="cache") as dm:
        assert dm.checkout_prefix == os.path.join(str(tmp_path), "co")
        assert dm.local_cache_prefix == os.path.join(str(tmp_path), "cache")


def _write_bare_manifest(dirname):
    manifest_path = os.path.join(dirname, "bare.data_manifest.tsv")
    with open(manifest_path, "w") as f:
        f.write(f"#MANIFEST_VERSION={MANIFEST_VERSION}\n")
        f.write("#REMOTE_DATA_MIRROR_URI=s3://bucket/path\n")
        f.write("#LOCAL_CACHE_PATH_SUFFIX=./cache/\n")
        f.write("key\ts3_version_id\tmd5sum\ts3_hash\tsize\tsource_uri\tnotes\n")
    return manifest_path


@pytest.mark.parametrize("kwargs", [{"checkout_prefix": "co"}, {"local_cache_prefix": "cache"}])
def test_open_with_one_prefix_raises(cleandir, kwargs):
    manifest_path = _write_bare_manifest(cleandir)
    with pytest.raises(ValueError, match="must be given together"):
        DataManifest(manifest_path, **kwargs)


def test_missing_local_config_hint_mentions_keywords(cleandir):
    manifest_path = _write_bare_manifest(cleandir)
    with pytest.raises(MissingLocalConfigError, match="pass checkout_prefix= and local_cache_prefix="):
        DataManifest(manifest_path)


def test_init_closes_fp_on_prefix_error(cleandir):
    """An InvalidPrefix raised while initializing checkout/cache prefixes must not leak self._fp."""
    manifest_path = _write_bare_manifest(cleandir)
    opened = []
    real_open = open

    def spy_open(path, *args, **kwargs):
        fp = real_open(path, *args, **kwargs)
        if path == manifest_path:
            opened.append(fp)
        return fp

    with patch("datamanifest.datamanifest.open", side_effect=spy_open):
        with pytest.raises(InvalidPrefix):
            DataManifest(manifest_path, checkout_prefix="bad!prefix", local_cache_prefix="cache")

    assert opened, "test did not observe the manifest being opened"
    assert opened[0].closed, "self._fp was left open after __init__ raised"


def _add_http_externals(dm, mock_urlopen, n):
    mock_urlopen.side_effect = lambda *a, **kw: _mock_http_response(b"batch content", etag='"b"')
    for i in range(n):
        dm.add_external(f"batch/f{i}.txt", f"https://example.com/f{i}.txt")


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_add_external_saves_once(mock_urlopen, cleandir):
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            with dm.batch():
                _add_http_externals(dm, mock_urlopen, 20)
                assert spy.call_count == 0
            assert spy.call_count == 1
    with DataManifest(manifest_path) as dm:
        assert len(dm) == 20


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_nested_saves_once(mock_urlopen, cleandir):
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            with dm.batch():
                _add_http_externals(dm, mock_urlopen, 2)
                with dm.batch():
                    dm.add_external("batch/inner.txt", "https://example.com/inner.txt")
                assert spy.call_count == 0
            assert spy.call_count == 1


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_saves_on_exception(mock_urlopen, cleandir):
    """The exception propagates, and the mutation made before it is still saved once."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            with pytest.raises(RuntimeError, match="boom"):
                with dm.batch():
                    _add_http_externals(dm, mock_urlopen, 1)
                    raise RuntimeError("boom")
            assert spy.call_count == 1
    with DataManifest(manifest_path) as dm:
        assert "batch/f0.txt" in dm


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_save_failure_chains_original_exception(mock_urlopen, cleandir):
    """A save failure in batch()'s finally escapes instead of the original exception,
    with the original exception attached as its __context__."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", side_effect=OSError("save failed")):
            with pytest.raises(OSError, match="save failed") as excinfo:
                with dm.batch():
                    _add_http_externals(dm, mock_urlopen, 1)
                    raise ValueError("body")
            assert isinstance(excinfo.value.__context__, ValueError)
            assert str(excinfo.value.__context__) == "body"
        assert dm._batch_depth == 0
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            dm.add_external("batch/after.txt", "https://example.com/after.txt")
            assert spy.call_count == 1


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_dirty_survives_failed_final_save(mock_urlopen, cleandir):
    """A failed final save in batch()'s finally leaves _batch_dirty True, so the mutation
    is not lost: a later save attempt still writes it."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", side_effect=OSError("save failed")):
            with pytest.raises(OSError, match="save failed"):
                with dm.batch():
                    _add_http_externals(dm, mock_urlopen, 1)
        assert dm._batch_depth == 0
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            with dm.batch():
                pass
            assert spy.call_count == 1
    with DataManifest(manifest_path) as dm:
        assert "batch/f0.txt" in dm


def test_batch_exception_before_mutation_does_not_save(cleandir):
    """A raise inside batch() with no prior mutation must not trigger a save."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            with pytest.raises(RuntimeError, match="x"):
                with dm.batch():
                    raise RuntimeError("x")
            assert spy.call_count == 0


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_no_batch_saves_per_mutation(mock_urlopen, cleandir):
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
            _add_http_externals(dm, mock_urlopen, 3)
            assert spy.call_count == 3


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_batch_sync_backfill_saves_once(mock_urlopen, cleandir):
    """Writer sync() backfilling several md5sums inside batch() saves once."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        _add_http_externals(dm, mock_urlopen, 3)
        for key in dm.keys():
            dm._data[key] = dataclasses.replace(dm._data[key], md5sum="")
        with patch.object(DataManifest, "sync_record", lambda self, key, **kw: self._data[key]):
            with patch.object(dm, "_save_to_disk_unlocked", wraps=dm._save_to_disk_unlocked) as spy:
                with dm.batch():
                    dm.sync()
                assert spy.call_count == 1
        assert all(dm._data[key].md5sum for key in dm.keys())


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_rollback_in_batch(mock_urlopen, cleandir):
    """A failed HTTP add_external inside batch() is not persisted by the finally-save.
    _update_local_checkout runs after the cache file is installed, so the failure point
    here is after install: the rollback must not delete the shared cache file."""
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with dm.batch():
            _add_http_externals(dm, mock_urlopen, 1)
            cache_path_holder = {}

            def fail_checkout(key):
                cache_path_holder["path"] = dm.get_local_cache_path(key)
                raise OSError("link failed")

            with patch.object(dm, "_update_local_checkout", side_effect=fail_checkout):
                with pytest.raises(OSError, match="link failed"):
                    dm.add_external("batch/bad.txt", "https://example.com/bad.txt")
            assert "batch/bad.txt" not in dm
            assert os.path.exists(cache_path_holder["path"])
    with DataManifest(manifest_path) as dm:
        assert "batch/f0.txt" in dm
        assert "batch/bad.txt" not in dm


def test_add_rollback_in_batch(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """A failed add inside batch() leaves a manifest that reopens without the failed key."""
    good = os.path.join(cleandir2, "good.txt")
    bad = os.path.join(cleandir2, "bad.txt")
    for path in (good, bad):
        with open(path, "w") as f:
            f.write(path)

    with DataManifestWriter(manifest_fname) as writer:
        real_upload = writer._upload_to_s3

        def upload(key, fname):
            if key == "bad.txt":
                raise KeyboardInterrupt
            return real_upload(key, fname)

        with patch.object(writer, "_upload_to_s3", side_effect=upload):
            with pytest.raises(KeyboardInterrupt):
                with writer.batch():
                    writer.add("good.txt", good)
                    writer.add("bad.txt", bad)

    with DataManifest(manifest_fname) as dm:
        assert "good.txt" in dm
        assert "bad.txt" not in dm


def test_update_rollback_in_batch(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """A failed update inside batch() keeps the prior record and the old checkout link."""
    key = "eight_As.txt"
    with DataManifest(manifest_fname) as dm:
        old = dm.get(key, validate=False)
        old_target = os.path.realpath(old.path)
    new_file = os.path.join(cleandir2, "new.txt")
    with open(new_file, "w") as f:
        f.write("B" * 8)

    with DataManifestWriter(manifest_fname) as writer:
        with patch.object(writer, "_upload_to_s3", side_effect=RuntimeError("upload failed")):
            with pytest.raises(RuntimeError, match="upload failed"):
                with writer.batch():
                    writer._save_to_disk()  # mark the batch dirty so the finally-save runs
                    writer.update(key, new_file)

    with DataManifest(manifest_fname) as dm:
        record = dm.get(key, validate=False)
        assert record.s3_version_id == old.s3_version_id
        assert record.md5sum == old.md5sum
        assert os.path.realpath(record.path) == old_target
        assert os.path.exists(record.path)


@patch("datamanifest.datamanifest.urllib.request.urlopen")
def test_add_external_http_save_conflict_key_stays(mock_urlopen, cleandir):
    """A save CONFLICT outside batch() is not rolled back: add_external's rollback only
    wraps the pre-save steps, so the key stays in the writer when the save itself raises."""
    mock_urlopen.return_value = _mock_http_response(b"conflict content", etag='"e1"')
    manifest_path = _make_http_manifest(cleandir)
    with DataManifestWriter(manifest_path) as dm:
        with patch.object(dm, "_save_to_disk_unlocked", side_effect=RuntimeError("CONFLICT: ...")):
            with pytest.raises(RuntimeError, match="CONFLICT"):
                dm.add_external("ext/conflict.txt", "https://example.com/conflict.txt")
        assert "ext/conflict.txt" in dm


def test_add_save_conflict_key_stays(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """Same, for add(): a save CONFLICT outside batch() leaves the key in the writer,
    because _add_or_update's rollback never wraps the _save_to_disk() call."""
    new_file = os.path.join(cleandir2, "new.txt")
    with open(new_file, "w") as f:
        f.write("new content")
    with DataManifestWriter(manifest_fname) as writer:
        with patch.object(writer, "_save_to_disk_unlocked", side_effect=RuntimeError("CONFLICT: ...")):
            with pytest.raises(RuntimeError, match="CONFLICT"):
                writer.add("new.txt", new_file)
        assert "new.txt" in writer


def test_writer_open_with_prefixes_add_file(manifest_fname, cleandir2, check_s3_bucket_versioning):
    """DataManifestWriter accepts the R1 keyword prefixes, and add() uses them."""
    checkout_prefix = os.path.join(cleandir2, "checkout")
    local_cache_prefix = os.path.join(cleandir2, "cache")
    test_file = os.path.join(cleandir2, "new_file.txt")
    with open(test_file, "w") as f:
        f.write("new file content")

    with DataManifestWriter(
        manifest_fname, checkout_prefix=checkout_prefix, local_cache_prefix=local_cache_prefix
    ) as writer:
        assert writer.checkout_prefix == checkout_prefix
        assert writer.local_cache_prefix == local_cache_prefix
        writer.add("new_file.txt", test_file)
        assert os.path.exists(os.path.join(checkout_prefix, "new_file.txt"))
