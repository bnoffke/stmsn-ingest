import os
import uuid

import pytest
from shapely.geometry import Point


@pytest.fixture()
def memory_fs():
    from fsspec.implementations.memory import MemoryFileSystem

    fs = MemoryFileSystem()
    yield fs
    fs.store.clear()


@pytest.fixture()
def sample_records():
    return [
        {"objectid": i, "name": f"row{i}", "geometry": Point(i, i).wkb.hex()}
        for i in range(5)
    ]


@pytest.fixture(scope="session")
def ephemeral_bucket():
    from google.cloud import storage
    from google.cloud.storage.bucket import LifecycleRuleDelete

    project = os.environ["STMSN_TEST_PROJECT"]  # fail fast if unset
    client = storage.Client(project=project)
    name = f"stmsn-ingest-test-{uuid.uuid4().hex[:12]}"
    bucket = client.bucket(name)
    bucket.lifecycle_rules = [LifecycleRuleDelete(age=1)]  # leak insurance
    client.create_bucket(bucket, location="us-central1")
    try:
        yield name
    finally:
        bucket.delete(force=True)


@pytest.fixture()
def gcs_fs():
    import gcsfs

    fs = gcsfs.GCSFileSystem()  # ADC, same as prod
    fs.invalidate_cache()
    return fs
