try:
    from celery.schedules import BaseSchedule, crontab, schedule, solar
except ModuleNotFoundError as error:
    if error.name != "celery":
        raise
    raise ModuleNotFoundError(
        "Celery schedules require papilio-tasks[celery].", name=error.name
    ) from error

__all__ = ["BaseSchedule", "crontab", "schedule", "solar"]
