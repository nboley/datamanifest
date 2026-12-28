"""Shared S3 test helpers.

Every S3 object a test run writes lives under RUN_PREFIX, so the session-finish
hook in conftest.py can purge the whole run and verify nothing is left behind.
Tests import this module as `from s3_helpers import ...` (not from conftest).
"""

import subprocess
import uuid

from urllib.parse import urlparse

import boto3
import botocore

from datamanifest.datamanifest import random_string


def _find_current_git_hash():
    try:
        res = subprocess.run(
            "git rev-parse --verify HEAD",
            shell=True,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        rv = res.stdout.strip().decode()
        if len(rv) == 0:
            rv = random_string(16)
    except subprocess.CalledProcessError:
        rv = random_string(16)
    return rv


S3_TEST_BUCKET = "karius-biomarker-data-assets"
S3_TEST_BASE_PATH = "test/datamanifest"
GIT_HASH = _find_current_git_hash()
RUN_PREFIX = f"{S3_TEST_BASE_PATH}/{GIT_HASH}-{uuid.uuid4().hex}/"

_s3_touched = False


def mark_s3_touched():
    global _s3_touched
    _s3_touched = True


def s3_was_touched():
    return _s3_touched


def run_s3_uri(tag):
    """Return a fresh S3 URI under this run's prefix."""
    return f"s3://{S3_TEST_BUCKET}/{RUN_PREFIX}{tag}-{random_string(16)}"


def _purge_versions(bucket_name, prefix):
    """Delete every object version and delete marker under a prefix.

    The test bucket has versioning enabled (DataManifest requires it), so
    .objects.filter().delete() and client.delete_object() are not enough: they
    only remove the *current* version of a key, leaving every noncurrent
    version behind and adding a delete marker on top. That residue is
    invisible to `aws s3 ls` and grows without bound across runs.
    .object_versions covers versions and delete markers both.

    Refuses any prefix outside RUN_PREFIX or any bucket other than
    S3_TEST_BUCKET, since the bucket holds production data.
    """
    if bucket_name != S3_TEST_BUCKET or not prefix.startswith(RUN_PREFIX):
        raise ValueError(
            f"Refusing to purge '{prefix}' in bucket '{bucket_name}': "
            f"not under the run prefix '{RUN_PREFIX}' in '{S3_TEST_BUCKET}'"
        )
    bucket = boto3.resource("s3").Bucket(bucket_name)
    bucket.object_versions.filter(Prefix=prefix).delete()


def purge_s3_prefix(uri):
    """Delete everything under a test datastore URI, including old versions."""
    parsed = urlparse(uri)
    _purge_versions(parsed.netloc, parsed.path.lstrip("/"))


def purge_prefix(prefix):
    """Delete all versions, delete markers and incomplete multipart uploads under prefix.

    Refuses any prefix outside RUN_PREFIX, since the bucket holds production data.
    """
    if not prefix.startswith(RUN_PREFIX):
        raise ValueError(f"Refusing to purge '{prefix}': not under the run prefix '{RUN_PREFIX}'")
    client = boto3.client("s3")
    for page in client.get_paginator("list_object_versions").paginate(Bucket=S3_TEST_BUCKET, Prefix=prefix):
        objects = [
            {"Key": v["Key"], "VersionId": v["VersionId"]}
            for v in page.get("Versions", []) + page.get("DeleteMarkers", [])
        ]
        for i in range(0, len(objects), 1000):
            resp = client.delete_objects(
                Bucket=S3_TEST_BUCKET, Delete={"Objects": objects[i:i + 1000], "Quiet": True}
            )
            if resp.get("Errors"):
                raise RuntimeError(f"delete_objects failed under '{prefix}': {resp['Errors']}")
    for upload in _list_multipart_uploads(client, prefix):
        client.abort_multipart_upload(Bucket=S3_TEST_BUCKET, Key=upload["Key"], UploadId=upload["UploadId"])


_multipart_access_denied_warned = False


def _list_multipart_uploads(client, prefix):
    """Yield incomplete multipart uploads under prefix.

    Some test identities lack s3:ListBucketMultipartUploads. Then the uploads cannot be
    listed (or aborted), so warn instead of failing the run; the bucket's lifecycle rule,
    if any, is the only cleanup for them. purge_prefix() and list_remaining() both call
    this on the same prefix, so the warning is shown once per run, not twice.
    """
    global _multipart_access_denied_warned
    try:
        for page in client.get_paginator("list_multipart_uploads").paginate(Bucket=S3_TEST_BUCKET, Prefix=prefix):
            yield from page.get("Uploads", [])
    except botocore.exceptions.ClientError as e:
        if e.response["Error"]["Code"] != "AccessDenied":
            raise
        if not _multipart_access_denied_warned:
            _multipart_access_denied_warned = True
            print(f"\nWARNING: cannot list multipart uploads under '{prefix}' (AccessDenied); not checked.")


def list_remaining(prefix):
    """Return every version, delete marker and multipart upload still under prefix."""
    client = boto3.client("s3")
    remaining = []
    for page in client.get_paginator("list_object_versions").paginate(Bucket=S3_TEST_BUCKET, Prefix=prefix):
        remaining += [("version", v["Key"], v["VersionId"]) for v in page.get("Versions", [])]
        remaining += [("delete_marker", v["Key"], v["VersionId"]) for v in page.get("DeleteMarkers", [])]
    remaining += [("upload", u["Key"], u["UploadId"]) for u in _list_multipart_uploads(client, prefix)]
    return remaining
