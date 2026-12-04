import sys
from importlib.metadata import version
from importlib.util import find_spec
from os import environ


def show_banner(mode: str, target: str) -> None:
    """Render a startup panel on an interactive CLI's error stream."""
    stream = sys.stderr
    if not stream.isatty():
        return

    title = f"Papilio Tasks {version('papilio-tasks')}"
    display_target = ascii(target)[1:-1]
    if find_spec("rich") is None:
        print(f"{title} | Starting {mode} | {display_target}", file=stream, flush=True)
        return

    from rich import box
    from rich.console import Console
    from rich.panel import Panel
    from rich.text import Text

    plain = bool(environ.get("NO_COLOR")) or environ.get("TERM") == "dumb"
    console = Console(file=stream, color_system=None if plain else "auto")
    content = Text()
    content.append("Starting  ", style="bold bright_blue")
    content.append(f"{mode}\n")
    content.append("Target    ", style="bold bright_blue")
    content.append(display_target)
    panel = Panel.fit(
        content,
        title=Text(title, style="bold"),
        title_align="left",
        box=box.ASCII if plain else box.ROUNDED,
        border_style="bright_blue",
        padding=(0, 1),
    )
    console.print(panel)
