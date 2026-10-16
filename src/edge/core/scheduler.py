from __future__ import annotations

import asyncio
import heapq
import inspect
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from collections.abc import Awaitable, Callable

logger = logging.getLogger(__name__)

Callback = Callable[[], Awaitable[None] | None]


@dataclass(order=True)
class _Job:
    deadline_ns: int
    sequence: int
    job_id: str = field(compare=False)
    name: str = field(compare=False)
    interval_ns: int | None = field(compare=False, default=None)
    callback: Callback = field(compare=False, default=lambda: None)
    cancelled: bool = field(compare=False, default=False)


class Scheduler:
    def __init__(self):
        self._jobs: list[_Job] = []
        self._jobs_by_id: dict[str, _Job] = {}
        self._sequence = 0
        self._wake = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._running = False

    async def start(self):
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run(), name="edge-scheduler")
        logger.info("Scheduler started")

    async def stop(self):
        if not self._running:
            return

        self._running = False
        self._wake.set()

        if self._task:
            await self._task
            self._task = None

        logger.info("Scheduler stopped")

    def schedule_at(self, when: datetime, callback: Callback, *, name: str | None = None) -> str:
        deadline_ns = self._deadline_from_datetime(when)
        return self._add(deadline_ns, callback, name or "job", None)

    def schedule_every(
        self,
        interval: float,
        callback: Callback,
        *,
        name: str | None = None,
        first_run: datetime | None = None,
    ) -> str:
        if interval <= 0:
            raise ValueError("interval must be > 0")

        interval_ns = int(interval * 1_000_000_000)

        if first_run:
            deadline_ns = self._deadline_from_datetime(first_run)
        else:
            deadline_ns = time.monotonic_ns() + interval_ns

        return self._add(
            deadline_ns,
            callback,
            name or "job",
            interval_ns,
        )

    def cancel(self, job_id: str) -> bool:
        job = self._jobs_by_id.pop(job_id, None)
        if not job:
            return False

        job.cancelled = True
        self._wake.set()

        logger.info("Job cancelled: name=%s id=%s", job.name, job.job_id)
        return True

    def _add(
        self,
        deadline_ns: int,
        callback: Callback,
        name: str,
        interval_ns: int | None,
    ) -> str:
        job_id = str(uuid.uuid4())[:8]

        job = _Job(
            deadline_ns=deadline_ns,
            sequence=self._sequence,
            job_id=job_id,
            name=name,
            interval_ns=interval_ns,
            callback=callback,
        )

        self._sequence += 1
        self._jobs_by_id[job_id] = job
        heapq.heappush(self._jobs, job)
        self._wake.set()

        logger.info(
            "Job scheduled: name=%s id=%s next=%s interval=%s",
            name,
            job_id,
            self._wall_time(deadline_ns),
            self._format_interval(interval_ns),
        )

        return job_id

    async def _run(self):
        while self._running:
            self._remove_cancelled()

            if not self._jobs:
                await self._wait_for_wake()
                continue

            job = self._jobs[0]
            now_ns = time.monotonic_ns()
            wait_ns = job.deadline_ns - now_ns

            if wait_ns > 0:
                logger.debug(
                    "Scheduler waiting: next=%s id=%s at=%s in=%.3fs",
                    job.name,
                    job.job_id,
                    self._wall_time(job.deadline_ns),
                    wait_ns / 1_000_000_000,
                )
                await self._wait_until(wait_ns)
                continue

            heapq.heappop(self._jobs)

            if job.cancelled:
                continue

            await self._execute(job)

            if job.interval_ns and not job.cancelled and self._running:
                self._reschedule(job)

            else:
                self._jobs_by_id.pop(job.job_id, None)

    async def _execute(self, job: _Job):
        actual_ns = time.monotonic_ns()
        delay_ms = (actual_ns - job.deadline_ns) / 1_000_000

        logger.info(
            "Job running: name=%s id=%s scheduled=%s actual=%s delay=%.3fms",
            job.name,
            job.job_id,
            self._wall_time(job.deadline_ns),
            self._wall_time(actual_ns),
            delay_ms,
        )

        started_ns = time.monotonic_ns()

        try:
            result = job.callback()

            if inspect.isawaitable(result):
                await result

            duration_ms = (time.monotonic_ns() - started_ns) / 1_000_000

            logger.info(
                "Job completed: name=%s id=%s duration=%.3fms",
                job.name,
                job.job_id,
                duration_ms,
            )

        except Exception:
            duration_ms = (time.monotonic_ns() - started_ns) / 1_000_000
            logger.exception(
                "Job failed: name=%s id=%s duration=%.3fms",
                job.name,
                job.job_id,
                duration_ms,
            )

    def _reschedule(self, job: _Job):
        # Absolute deadline: prevents scheduler drift.
        job.deadline_ns += job.interval_ns

        now_ns = time.monotonic_ns()

        if job.deadline_ns <= now_ns:
            missed = (now_ns - job.deadline_ns) // job.interval_ns + 1
            job.deadline_ns += missed * job.interval_ns

            logger.warning(
                "Job missed deadline: name=%s id=%s missed=%d next=%s",
                job.name,
                job.job_id,
                missed,
                self._wall_time(job.deadline_ns),
            )

        heapq.heappush(self._jobs, job)

    async def _wait_until(self, wait_ns: int):
        timeout = wait_ns / 1_000_000_000

        self._wake.clear()

        try:
            await asyncio.wait_for(self._wake.wait(), timeout)
        except asyncio.TimeoutError:
            pass

    async def _wait_for_wake(self):
        self._wake.clear()
        await self._wake.wait()

    def _remove_cancelled(self):
        while self._jobs and self._jobs[0].cancelled:
            heapq.heappop(self._jobs)

    @staticmethod
    def _deadline_from_datetime(when: datetime) -> int:
        if when.tzinfo is None:
            raise ValueError("datetime must contain timezone")

        now_wall = datetime.now(timezone.utc)
        now_mono = time.monotonic_ns()
        delta = when.astimezone(timezone.utc) - now_wall

        return now_mono + max(0, int(delta.total_seconds() * 1_000_000_000))

    @staticmethod
    def _wall_time(deadline_ns: int) -> str:
        delta_ns = deadline_ns - time.monotonic_ns()
        dt = datetime.now(timezone.utc) + timedelta(
            microseconds=delta_ns / 1000
        )
        return dt.astimezone().isoformat(timespec="milliseconds")

    @staticmethod
    def _format_interval(interval_ns: int | None) -> str:
        if interval_ns is None:
            return "once"

        return f"{interval_ns / 1_000_000_000:.3f}s"
    
    