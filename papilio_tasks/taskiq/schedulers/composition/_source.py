from taskiq import ScheduledTask, ScheduleSource


class RouterScheduleSource(ScheduleSource):
    def __init__(self) -> None:
        self.declarations: dict[str, ScheduledTask] = {}
        self._active: dict[str, ScheduledTask] | None = None

    @property
    def started(self) -> bool:
        return self._active is not None

    async def startup(self) -> None:
        self._active = {
            key: schedule.model_copy(deep=True)
            for key, schedule in self.declarations.items()
        }

    async def get_schedules(self) -> list[ScheduledTask]:
        if self._active is None:
            return []
        schedules = self._active.values()
        return list(schedules)

    def post_send(self, task: ScheduledTask) -> None:
        if self._active is not None and task.time is not None:
            self._active.pop(task.schedule_id, None)

    async def shutdown(self) -> None:
        self._active = None
