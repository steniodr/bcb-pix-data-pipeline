import pytest

from bcb_ingest.landing import LocalWriter
from bcb_ingest.sgs import build_session


@pytest.fixture
def writer(tmp_path):
    return LocalWriter(tmp_path)


@pytest.fixture
def session():
    return build_session(total_retries=0)
