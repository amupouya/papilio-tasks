import sys
from importlib.metadata import version
from os import environ

_BUTTERFLY = r"""       \       /
  .--.  \     /  .--.
 /    `-. \ / .-'    \
|  .--.  `-V-'  .--.  |
 \ `-. `-. | .-' .-' /
  `-._`-._\|/_.-'_.-'
      / .-'|`-. \
      \_/  |  \_/"""


def show_banner(mode: str, target: str) -> None:
    """Show startup context once in the interactive CLI process."""
    stream = sys.stderr
    if not stream.isatty():
        return

    title = f"Papilio Tasks {version('papilio-tasks')}"
    art = _BUTTERFLY
    if not environ.get("NO_COLOR") and environ.get("TERM") != "dumb":
        art = f"\033[96m{art}\033[0m"
        title = f"\033[1;94m{title}\033[0m"

    display_target = ascii(target)[1:-1]
    print(
        f"\n{art}\n\n{title}\nStarting {mode}  {display_target}\n",
        file=stream,
        flush=True,
    )
