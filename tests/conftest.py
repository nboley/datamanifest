from s3_helpers import RUN_PREFIX, S3_TEST_BUCKET, list_remaining, purge_prefix, s3_was_touched


def pytest_sessionfinish(session, exitstatus):
    """Purge everything this run wrote to S3, then fail the run if anything is left."""
    if not s3_was_touched():
        return
    purge_prefix(RUN_PREFIX)
    remaining = list_remaining(RUN_PREFIX)
    if remaining:
        print(f"\nS3 objects left under s3://{S3_TEST_BUCKET}/{RUN_PREFIX} after purge:")
        for entry in remaining:
            print(f"  {entry}")
        session.exitstatus = 1
