try:
    from dishka import Provider, Scope
except ModuleNotFoundError as error:
    if error.name != "dishka":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-inbox-postgresql-dishka] to use InboxProvider.",
        name=error.name,
    ) from error

from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncSession

from .. import Inbox


class InboxProvider(Provider):
    """Bind the native inbox to the subscriber's existing SQLAlchemy session."""

    def __init__(self, table: Table) -> None:
        super().__init__()
        self._table = table
        self.provide(self._inbox, scope=Scope.REQUEST)

    def _inbox(self, session: AsyncSession) -> Inbox:
        return Inbox(session, self._table)
