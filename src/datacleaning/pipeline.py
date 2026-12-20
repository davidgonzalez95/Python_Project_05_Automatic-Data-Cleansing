import time
from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd

Step = Callable[[pd.DataFrame], pd.DataFrame]


@dataclass
class StepResult:
    step: str
    status: str
    rows_before: int
    rows_after: int | None = None
    seconds: float = 0.0
    error: str | None = None


class CleaningPipeline:
    """Runs named steps in order and records what each one did.

    If a step fails, the pipeline stops and returns the data as it was before that step,
    together with the log, so a bad step never leaves half-cleaned data behind silently.
    """

    def __init__(self) -> None:
        self.steps: list[tuple[str, Step]] = []

    def add_step(self, name: str, function: Step) -> "CleaningPipeline":
        self.steps.append((name, function))
        return self

    def run(self, df: pd.DataFrame) -> tuple[pd.DataFrame, list[StepResult]]:
        log: list[StepResult] = []
        current = df.copy()
        for name, function in self.steps:
            start = time.perf_counter()
            before = len(current)
            try:
                result = function(current)
            except Exception as exc:  # report the failure and stop
                log.append(StepResult(name, "failed", before, None, time.perf_counter() - start, str(exc)))
                break
            current = result
            log.append(StepResult(name, "success", before, len(current), time.perf_counter() - start))
        return current, log
