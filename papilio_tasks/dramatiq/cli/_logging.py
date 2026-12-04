from io import TextIOBase
from re import compile
from typing import TextIO

from rich.console import Console
from rich.text import Text

_LEVEL = compile(
    r"^\[[^\]\n]+\] \[PID \d+\] \[[^\]\n]+\] \[[^\]\n]+\] "
    r"\[(DEBUG|INFO|WARNING|ERROR|CRITICAL)\]"
)
_STYLE = {
    "DEBUG": "dim",
    "INFO": "green",
    "WARNING": "yellow",
    "ERROR": "red",
    "CRITICAL": "bold red",
}


class TerminalLogs(TextIOBase):
    """Style the level in native log records streamed by the parent process."""

    def __init__(self, stream: TextIO) -> None:
        self._stream = stream
        self._console = Console(file=stream)

    def write(self, text: str, /) -> int:
        match = _LEVEL.match(text)
        if match is None:
            return self._stream.write(text)

        output = Text(text, end="")
        start, end = match.span(1)
        output.stylize(_STYLE[match.group(1)], start, end)
        self._console.print(output, end="", soft_wrap=True, highlight=False)
        return len(text)

    def flush(self) -> None:
        self._stream.flush()
