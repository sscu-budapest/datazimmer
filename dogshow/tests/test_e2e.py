"""The whole loop through the ``dz`` CLI — collect → run → validate → draw → sql →
publish → pull — as the integration smoke test."""

from pathlib import Path

from datazimmer.cli import main

from tests.site.runner import relay_worker


def test_cli_full_loop(project, tmp_path, capsys):
    with relay_worker():
        assert main(["collect", "dog-federation"]) == 0
    assert main(["run"]) == 0  # parse + aggregate
    assert main(["run"]) == 0
    assert "nothing to run" in capsys.readouterr().out

    with relay_worker():
        assert main(["collect", "dog-federation"]) == 0  # a new depot run
    assert main(["run"]) == 0
    assert "'parse'" in capsys.readouterr().out
    assert main(["validate"]) == 0
    assert main(["draw", "--out", "erd.md"]) == 0
    assert Path("erd.md").exists()
    assert main(["sql", "--constr", f"sqlite:///{tmp_path / 'dog.db'}"]) == 0
    assert main(["schema", "export", "--out", "schemas"]) == 0
    assert (Path("schemas") / "dogs.json").exists()

    assert main(["publish"]) == 0  # -> _remote (local backend)
    assert main(["pull", "_remote/dogshow"]) == 0
