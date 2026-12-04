try:
    from sqlalchemy_inbox import CleanupResult, Inbox, InboxCleaner, make_inbox_table
except ModuleNotFoundError as error:
    if error.name != "sqlalchemy_inbox":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-inbox-postgresql] to use the PostgreSQL inbox.",
        name=error.name,
    ) from error

__all__ = ["CleanupResult", "Inbox", "InboxCleaner", "make_inbox_table"]
