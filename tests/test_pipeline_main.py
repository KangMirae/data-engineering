import pytest

from pipeline import main as pipeline_main


def test_cli_help_exits_zero():
    with pytest.raises(SystemExit) as exc:
        pipeline_main.main(["--help"])
    assert exc.value.code == 0
