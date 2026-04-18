from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timezone

from models import DoneEvent, JobStatus, StepEvent


class JobFeed:
    """Append-only event log + wait/notify. Single producer, N consumers."""

    def __init__(self) -> None:
        self._history: list[StepEvent | DoneEvent] = []
        self._cond = asyncio.Condition()
        self._closed = False

    async def publish(self, event: StepEvent | DoneEvent) -> None:
        async with self._cond:
            self._history.append(event)
            self._cond.notify_all()

    async def close(self) -> None:
        async with self._cond:
            self._closed = True
            self._cond.notify_all()

    async def tail(self, from_seq: int = 0) -> AsyncIterator[StepEvent | DoneEvent]:
        while True:
            async with self._cond:
                while from_seq >= len(self._history) and not self._closed:
                    await self._cond.wait()
                batch = self._history[from_seq:]
                from_seq = len(self._history)
                done = self._closed and not batch
            for event in batch:
                yield event
            if done:
                return


class Job:
    def __init__(self, job_id: str, url: str) -> None:
        self.status = JobStatus(
            job_id=job_id, url=url, state="running",
            started_at=datetime.now(timezone.utc),
        )
        self.feed = JobFeed()

    async def publish(self, event: StepEvent | DoneEvent) -> None:
        self.status.events.append(event)
        await self.feed.publish(event)


class JobManager:
    def __init__(self) -> None:
        self._jobs: dict[str, Job] = {}
        self._tasks: set[asyncio.Task] = set()

    def create(self, job_id: str, url: str) -> Job:
        job = Job(job_id, url)
        self._jobs[job_id] = job
        return job

    def get(self, job_id: str) -> Job | None:
        return self._jobs.get(job_id)

    def spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def shutdown(self) -> None:
        for t in list(self._tasks):
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
