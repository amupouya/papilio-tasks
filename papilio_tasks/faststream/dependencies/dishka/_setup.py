from ._native import AsgiFastStream, AsyncContainer, FastStream
from ._native import setup_dishka as bind_dishka

_SETUP_KEY = "papilio_faststream_dishka"


def setup_dishka(
    container: AsyncContainer,
    app: FastStream | AsgiFastStream,
    *,
    finalize_container: bool = False,
) -> None:
    """Enable subscriber injection for the app's brokers before startup.

    Pass finalize_container=True when this app owns the container and should
    close it after the brokers shut down. Shared containers stay caller-owned.
    """
    brokers = tuple(app.brokers)
    if not brokers:
        raise ValueError("Add the FastStream brokers before setting up Dishka.")

    configuration = (container, finalize_container, brokers)
    previous = app.context.get(_SETUP_KEY)
    if previous is not None:
        if previous != configuration:
            raise ValueError(
                "This FastStream app already has a different Dishka setup."
            )
        return

    for broker in brokers:
        bind_dishka(container, broker=broker, auto_inject=True)
    if finalize_container:
        app.after_shutdown(container.close)
    app.context.set_global(_SETUP_KEY, configuration)
