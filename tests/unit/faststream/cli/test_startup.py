import re
import sys
from pathlib import Path

import pytest

from papilio_tasks.faststream.cli._main import main


@pytest.mark.parametrize(
    ("group", "mode", "terminal", "plain"),
    (
        ("worker", "FastStream worker", True, False),
        ("outbox", "FastStream outbox relay", True, True),
        ("worker", "FastStream worker", False, False),
    ),
)
def test_banner_uses_the_native_target_with_options_before_it(
    group: str,
    mode: str,
    terminal: bool,
    plain: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "banner_example.py").write_text(
        "from faststream import FastStream\napp = FastStream()\n"
    )

    def run_application(_app: object, /, **_options: object) -> None:
        return

    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    monkeypatch.setattr(
        "faststream._internal.cli.main._run_imported_app", run_application
    )
    monkeypatch.setattr(sys.stderr, "isatty", lambda: terminal)
    monkeypatch.setenv("TERM", "xterm")
    monkeypatch.setenv("NO_COLOR", "1" if plain else "")
    command = [
        group,
        "run",
        "--log-level",
        "debug",
        "--app-dir",
        str(tmp_path),
        "banner_example:app",
    ]

    with pytest.raises(SystemExit) as exit_info:
        main(command)
    assert exit_info.value.code == 0
    output = capsys.readouterr().err
    if terminal:
        text = re.sub(r"\x1b\[[0-9;]*m", "", output)
        assert text.count("Papilio Tasks") == 1
        assert f"Starting  {mode}" in text
        assert "Target    banner_example:app" in text
        assert ("\x1b[" in output) is (not plain)
    else:
        assert output == ""
