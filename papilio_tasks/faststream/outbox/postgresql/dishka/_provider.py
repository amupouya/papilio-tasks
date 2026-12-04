try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-outbox-postgresql-dishka] to use this provider.",
        name=error.name,
    ) from error

from sqlalchemy.ext.asyncio import AsyncSession

from .. import OutboxWriter, PostgresOutbox


class OutboxWriterProvider(Provider):
    """Bind a writer to the AsyncSession the application provides."""

    def __init__(self, outbox: PostgresOutbox, *, scope: Scope = Scope.REQUEST) -> None:
        super().__init__()
        self._outbox = outbox
        self.provide(self._writer, scope=scope)

    def _writer(self, session: AsyncSession) -> OutboxWriter:
        return self._outbox.writer(session)
