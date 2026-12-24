"""Lightweight task timing used by the pipeline summary and the benchmark."""

import time
from contextlib import contextmanager


class TaskTimer:
    def __init__(self):
        self.durations: dict[str, float] = {}

    @contextmanager
    def track(self, name: str):
        start = time.perf_counter()
        try:
            yield
        finally:
            self.durations[name] = round(time.perf_counter() - start, 3)

    def as_dict(self) -> dict[str, float]:
        return dict(self.durations)
