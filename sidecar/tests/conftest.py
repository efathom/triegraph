import pytest

from tests.fake_server import Scripted, start


@pytest.fixture
def fake():
    servicer = Scripted()
    server, addr = start(servicer)
    yield servicer, addr
    server.stop(None)
