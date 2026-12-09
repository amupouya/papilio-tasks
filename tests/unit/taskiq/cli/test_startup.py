import re
import sys
from importlib.metadata import version

import pytest
from taskiq.cli.scheduler.args import SchedulerArgs
from taskiq.cli.worker.args import WorkerArgs

from papilio_tasks.taskiq.cli import _scheduler, _worker
from papilio_tasks.taskiq.cli._main import main


@pytest.mark.parametrize(
    ("group", "command", "mode", "terminal", "plain"),
    (
        ("broker", "run", "worker", True, False),
        ("scheduler", "beat", "beat", True, True),
        ("broker", "run", "worker", False, False),
    ),
)
def test_banner_on_cli_startup(
    group: str,
    command: str,
    mode: str,
    terminal: bool,
    plain: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    async def serve(config: SchedulerArgs) -> None:
        assert config.scheduler == "jobs:target"

    def run_worker(config: WorkerArgs) -> int:
        assert config.broker == "jobs:target"
        return 0

    monkeypatch.setattr(_scheduler, "_serve", serve)
    monkeypatch.setattr(_worker, "run_worker", run_worker)
    monkeypatch.setattr(sys.stderr, "isatty", lambda: terminal)
    monkeypatch.setenv("TERM", "xterm")
    monkeypatch.setenv("NO_COLOR", "1" if plain else "")

    assert main([group, command, "jobs:target"]) == 0
    output = capsys.readouterr()
    assert output.out == ""
    if terminal:
        rendered = re.sub(r"\x1b\[[0-9;]*m", "", output.err)
        assert rendered.count("papilio-tasks") == 1
        assert re.search(rf"Version +{re.escape(version('papilio-tasks'))}", rendered)
        assert f"Starting Taskiq {mode}" in rendered
        assert re.search(r"Target +jobs:target", rendered)
        assert ("\x1b[" in output.err) is (not plain)
    else:
        assert output.err == ""
