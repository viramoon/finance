"""Small, best-effort timings outside the sealed charges and event protocols."""

from dataclasses import dataclass, field
import platform
import sys
import time

from ...core.research_plan import digest, encode
from .events import Event
from .exchange import Release
from .storage import Local


@dataclass
class Trace:
    started_ms: int = field(default_factory=lambda: time.time_ns() // 1_000_000)
    _since: int = field(default_factory=time.monotonic_ns)
    stages: dict[str, int] = field(default_factory=dict)
    current: str | None = "data_check"
    transfer: tuple[int, int] | None = None
    reason: str | None = None
    released: bool | None = None

    def begin(self, name: str | None) -> None:
        now = time.monotonic_ns()
        if self.current:
            key = self.current
            self.stages[key] = (
                self.stages.get(key, 0) + (now - self._since) // 1_000_000
            )
        self._since = now
        self.current = name

    def save(self, local: Local, release: Release, claim: Event) -> None:
        # The charge has already settled. No remote write, admission or retry
        # can depend on the presence of this optional local measurement.
        try:
            self.begin(None)
            local.put(
                f"execution-{claim.attempt}.json",
                encode(
                    dict(
                        schema="node-measurement.v1",
                        claim=claim.key,
                        started_ms=self.started_ms,
                        ended_ms=time.time_ns() // 1_000_000,
                        stages=self.stages,
                        transfer=self.transfer,
                        input=release.plan.study,
                        engine=release.engine,
                        synthetic=release.request.snapshot == "synthetic",
                        python=".".join(map(str, sys.version_info[:3])),
                        arch=platform.machine(),
                        reason=self.reason,
                        released=self.released,
                    )
                ),
            )
        except (OSError, RuntimeError, TypeError, ValueError):
            return


@dataclass
class SessionTrace(Trace):
    purpose: str = "legacy"
    simulated: bool = False
    engine: str | None = None
    program: str | None = None
    downloaded: int | None = None
    resumed_step: int | None = None
    environment: str | None = None
    wheels: str | None = None
    output: str | None = None
    inputs: str | None = None

    def save_session(self, path, plan, shard, name) -> None:
        try:
            self.begin(None)
            local = Local(path.parent, create=False)
            attempt = digest(encode([plan, shard, name]))
            local.put(
                f"execution-{attempt}.json",
                encode(
                    dict(
                        schema="session-measurement.v1",
                        attempt=attempt,
                        started_ms=self.started_ms,
                        ended_ms=time.time_ns() // 1_000_000,
                        stages=self.stages,
                        downloaded=self.downloaded,
                        resumed=self.resumed_step,
                        environment=self.environment,
                        wheels=self.wheels,
                        output=self.output,
                        inputs=self.inputs,
                        purpose=self.purpose,
                        simulated=self.simulated,
                        engine=self.engine,
                        program=self.program,
                    )
                ),
            )
        except (OSError, RuntimeError, TypeError, ValueError):
            return
