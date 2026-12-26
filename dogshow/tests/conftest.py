"""Fixtures: the federation site (session) + an isolated project per test.

``project`` redirects everything a run touches into ``tmp_path`` — the aswan
depot (``ASWAN_DEPOT_ROOT``), the dz state/data/_remote dirs (via ``chdir``) —
and exports ``DOGSHOW`` on ``PYTHONPATH`` so spawned aswan workers can import
``src.collection`` to unpickle the handlers.

``built`` clones a session-scoped template that collected once and ran the whole
pipeline, so the aswan collection is paid a single time rather than per test.
Every step's fingerprint is a function of the step code and of its inputs'
fingerprints — the depot's saved run ids for ``parse``, the producer's
fingerprint for a produced table — so cloning the depot, the built ``data/`` and
``.datazimmer/`` makes a subsequent ``pipeline.run()`` skip every step
deterministically. Tests that need a real collection from scratch
(``test_collection``, ``test_e2e``) use ``project``.
"""

import os
import shutil
from pathlib import Path

import pytest
from aswan.constants import DEPOT_ROOT_ENV_VAR
from datazimmer.remote import CACHE_ENV_VAR

from tests.site.federation import federation_app_creator, federation_port
from tests.site.runner import AppRunner, relay_worker

DOGSHOW = Path(__file__).resolve().parents[1]
DEPOTS = "depots"


def _isolate(tmp_path, monkeypatch):
    """Point a clean dz project at ``tmp_path``: depot, pull cache, cwd, imports."""
    monkeypatch.setenv(DEPOT_ROOT_ENV_VAR, str(tmp_path / DEPOTS))
    # keep `dz pull` hermetic — otherwise it localizes into ~/.cache/datazimmer
    monkeypatch.setenv(CACHE_ENV_VAR, str(tmp_path / "cache"))
    # spawned aswan workers import src.collection to unpickle handlers, and pick
    # up the root-level sitecustomize that starts subprocess coverage; append so
    # the dockerized coverage run's own PYTHONPATH survives.
    existing = os.environ.get("PYTHONPATH", "")
    monkeypatch.setenv(
        "PYTHONPATH", os.pathsep.join(filter(None, [str(DOGSHOW), existing]))
    )
    shutil.copy(DOGSHOW / "pyproject.toml", tmp_path / "pyproject.toml")
    monkeypatch.chdir(tmp_path)


@pytest.fixture(scope="session")
def federation():
    runner = AppRunner(federation_app_creator, federation_port).start()
    yield runner
    runner.stop()


@pytest.fixture
def project(tmp_path, monkeypatch, federation):
    _isolate(tmp_path, monkeypatch)
    import src

    return src


@pytest.fixture(scope="session")
def _collected_template(tmp_path_factory, federation):
    """Run the full pipeline once (real collection) into a session template."""
    template = tmp_path_factory.mktemp("template")
    with pytest.MonkeyPatch.context() as mp:
        _isolate(template, mp)
        import src

        with relay_worker():
            src.get_collector().run()
        src.pipeline.run()
    return template


@pytest.fixture
def built(tmp_path, monkeypatch, _collected_template):
    """A project pre-populated by cloning the session template's built outputs.

    A ``pipeline.run()`` here skips every step (all up to date) unless the test
    changes an input — no collection, so these tests are near-instant.
    """
    _isolate(tmp_path, monkeypatch)
    for built_dir in (DEPOTS, "data", ".datazimmer"):
        shutil.copytree(_collected_template / built_dir, tmp_path / built_dir)
    import src

    return src
