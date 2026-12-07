"""Every failure and recovery drill, run for real on a throwaway DuckDB database (~3 min).

The drills live in retailflow/scenarios.py so they can also be run by hand and documented
(python -m retailflow.scenarios). Each one breaks something, runs the real pipeline and
checks both the failure and the recovery.
"""

import pytest

from retailflow.scenarios import DRILLS, report, run_drills

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def outcomes(tmp_path_factory):
    results = run_drills(list(DRILLS), tmp_path_factory.mktemp("drills"))
    return {o.name: o for o in results}


@pytest.mark.parametrize("name", list(DRILLS))
def test_drill(outcomes, name):
    outcome = outcomes[name]
    assert outcome.passed, report([outcome])
