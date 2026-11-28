import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from sim.roads import load_roads  # noqa: E402

T0 = 1_800_000_000.0


@pytest.fixture(scope="session")
def net():
    n = load_roads()
    assert n is not None
    return n
