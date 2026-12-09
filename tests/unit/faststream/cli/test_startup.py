import re
import sys
from io import StringIO
from logging import StreamHandler, getLogger
from pathlib import Path

import pytest
from faststream._internal.logger.formatter import ColourizedFormatter

from papilio_tasks.faststream.cli._logging import format_native_logs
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
        assert text.count("papilio-tasks") == 1
        assert f"Starting {mode}" in text
        assert re.search(r"Target +banner_example:app", text)
        assert ("\x1b[" in output) is (not plain)
    else:
        assert output == ""


@pytest.mark.parametrize("plain", (False, True))
def test_native_log_format_keeps_delivery_context_and_exception(
    plain: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Terminal(StringIO):
        def isatty(self) -> bool:
            return True

    stream = Terminal()
    handler = StreamHandler(stream)
    formatter = ColourizedFormatter(
        "%(asctime)s %(levelname)-8s - %(queue)s | %(message_id)s - %(message)s",
        use_colors=True,
    )
    handler.setFormatter(formatter)
    logger = getLogger("test.faststream")
    monkeypatch.setattr(logger, "handlers", [handler])
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setenv("TERM", "xterm")
    monkeypatch.setenv("NO_COLOR", "1" if plain else "")
    monkeypatch.setenv("FASTSTREAM_CLI_RICH_MODE", "rich")

    with format_native_logs({logger: stream}):
        try:
            raise ValueError("Invalid order")
        except ValueError:
            logger.exception(
                "Processing failed",
                extra={"queue": "billing", "message_id": "ORD-42"},
            )

    raw_output = stream.getvalue()
    rendered = re.sub(r"\x1b\[[0-9;]*m", "", raw_output)
    assert "ERROR" in rendered
    assert "billing | ORD-42 - Processing failed" in rendered
    assert "ValueError: Invalid order" in rendered
    assert ("\x1b[" in raw_output) is (not plain)
    assert ("╭" in rendered) is (not plain)
    assert logger.handlers == [handler]
    assert formatter.use_colors
