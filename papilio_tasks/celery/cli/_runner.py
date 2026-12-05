import sys
from collections.abc import Sequence
from contextlib import ExitStack

from celery import maybe_patch_concurrency


def run_native(
    arguments: Sequence[str],
    *,
    prog_name: str,
    service: tuple[str, str] | None = None,
    plain: bool = False,
) -> int:
    original = sys.argv
    # Celery reads sys.argv itself for pool selection and detached workers.
    sys.argv = [original[0], *arguments]
    try:
        # A Papilio service target named "multi" is still an app module.
        if service is not None or "multi" not in arguments:
            try:
                maybe_patch_concurrency()
            except ModuleNotFoundError as error:
                if error.name != "gevent":
                    raise
                print(
                    f"{prog_name}: install papilio-tasks[celery-gevent] for this pool.",
                    file=sys.stderr,
                )
                return 2

        from celery.bin.celery import celery

        with ExitStack() as presentation:
            if service is not None:
                from ._logging import service_presentation

                command, target = service
                presentation.enter_context(
                    service_presentation(command, target, plain=plain)
                )
            celery.main(
                args=arguments, prog_name=prog_name, auto_envvar_prefix="CELERY"
            )
    finally:
        sys.argv = original
    return 0
