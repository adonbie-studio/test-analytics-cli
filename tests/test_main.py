from typer.testing import CliRunner

from test_analytics_cli import __version__
from test_analytics_cli.main import app


def test_version():
    result = CliRunner().invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == __version__


def test_live_run_id_prints_a_fresh_local_identifier():
    from typer.testing import CliRunner

    from test_analytics_cli.main import app

    runner = CliRunner()
    first, second = runner.invoke(app, ["live-run-id"]), runner.invoke(app, ["live-run-id"])

    assert first.exit_code == 0 and first.output.startswith("local-")
    assert first.output != second.output
