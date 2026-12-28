"""Manual benchmark for design doc 7.4: cold-download throughput and peak RSS.

Compares the v1.3.0 download path (download_file, no verification) with the 2.0.0 path
(download_fileobj into _HashingWriter -> .dm-tmp- temp -> size/md5 check -> os.replace).

Not part of the test suite. Read-only against S3; writes only to --dest.
"""
import argparse
import os
import resource
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import boto3

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(_REPO_ROOT, "src"))
from datamanifest.datamanifest import _HashingWriter, _TRANSFER_CONFIG  # noqa: E402


def peak_rss_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def old_path(bucket, key, dest):
    """v1.3.0: download_file straight to the final cache path, no verification."""
    boto3.resource("s3").Bucket(bucket).Object(key).download_file(dest)
    return os.path.getsize(dest), None


def new_path(bucket, key, dest, compute_md5):
    """2.0.0: stream through _HashingWriter into a temp, then atomically install."""
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(dest), prefix=".dm-tmp-")
    try:
        with os.fdopen(fd, "wb") as fh:
            sink = _HashingWriter(fh, compute_md5=compute_md5)
            boto3.resource("s3").Bucket(bucket).Object(key).download_fileobj(
                sink, Config=_TRANSFER_CONFIG
            )
        os.replace(tmp, dest)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return sink.bytes_written, sink.hexdigest()


def one_run(mode, bucket, key, dest_dir, n_parallel):
    paths = [os.path.join(dest_dir, f"bench-{i}.bin") for i in range(n_parallel)]
    for p in paths:
        if os.path.exists(p):
            os.unlink(p)

    def work(p):
        if mode == "old":
            return old_path(bucket, key, p)
        return new_path(bucket, key, p, compute_md5=(mode == "new-md5"))

    start = time.monotonic()
    if n_parallel == 1:
        results = [work(paths[0])]
    else:
        with ThreadPoolExecutor(max_workers=n_parallel) as ex:
            results = list(ex.map(work, paths))
    elapsed = time.monotonic() - start

    total_bytes = sum(r[0] for r in results)
    for p in paths:
        if os.path.exists(p):
            os.unlink(p)
    return elapsed, total_bytes, results[0][1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--dest", required=True)
    ap.add_argument("--mode", required=True, choices=["old", "new", "new-md5"])
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--parallel", type=int, default=1)
    args = ap.parse_args()

    os.makedirs(args.dest, exist_ok=True)
    times = []
    for i in range(args.runs):
        elapsed, total_bytes, digest = one_run(
            args.mode, args.bucket, args.key, args.dest, args.parallel
        )
        times.append(elapsed)
        mib = total_bytes / (1024.0 * 1024.0)
        print(
            f"{args.mode} parallel={args.parallel} run={i + 1} "
            f"{elapsed:.1f}s {mib:.0f}MiB {mib / elapsed:.0f}MiB/s md5={digest}",
            flush=True,
        )
    times.sort()
    print(
        f"RESULT mode={args.mode} parallel={args.parallel} "
        f"median={times[len(times) // 2]:.1f}s peak_rss={peak_rss_mib():.0f}MiB",
        flush=True,
    )


if __name__ == "__main__":
    main()
