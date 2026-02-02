"""Pytest configuration for ETL ODS tests to enforce sequential execution."""

import os
import time
from pathlib import Path

import pytest
from loguru import logger


@pytest.fixture(autouse=True)
def etl_ods_sequential_execution(request):
    """
    Force sequential execution of ETL ODS tests by using a file-based lock.

    This prevents tests from running concurrently and interfering with each other
    when they use shared AWS resources (SQS queues, CloudWatch logs, etc.).
    """
    # Only apply this fixture to tests marked with etl-ods
    if "etl-ods" not in [marker.name for marker in request.node.iter_markers()]:
        yield
        return

    lock_file = Path("/tmp/etl_ods_test_lock")
    max_wait_time = 300  # 5 minutes maximum wait
    check_interval = 1  # Check every second
    elapsed_time = 0

    # Wait for any other test to finish
    while lock_file.exists() and elapsed_time < max_wait_time:
        logger.debug(
            f"Test {request.node.name} waiting for lock... ({elapsed_time}s elapsed)"
        )
        time.sleep(check_interval)
        elapsed_time += check_interval

    if elapsed_time >= max_wait_time:
        logger.warning(
            f"Test {request.node.name} timed out waiting for lock after {max_wait_time}s"
        )
        # Remove stale lock and proceed
        if lock_file.exists():
            lock_file.unlink()

    # Create lock file with test information
    try:
        lock_file.write_text(f"{request.node.name}\n{time.time()}\n{os.getpid()}")
        logger.info(f"Test {request.node.name} acquired lock")
    except Exception as e:
        logger.error(f"Failed to create lock file: {e}")

    # Run the test
    yield

    # Release the lock
    try:
        if lock_file.exists():
            lock_file.unlink()
            logger.info(f"Test {request.node.name} released lock")
    except Exception as e:
        logger.error(f"Failed to remove lock file: {e}")
