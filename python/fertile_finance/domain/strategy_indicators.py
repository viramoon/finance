"""Use the same Rust indicator engine as the chart for closed strategy bars."""

from collections.abc import Callable, Mapping, Sequence
from contextlib import closing, suppress
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import json
import os
from pathlib import Path
import select
import subprocess
from typing import Protocol, TYPE_CHECKING

from ..core.research_errors import ResearchError

if TYPE_CHECKING:
    from nautilus_trader.model.data import Bar


BUILTIN_EVALUATOR_ID = "fertile.finance/f6-strategy-indicators/v1"
_CHUNK_BARS = 256
_NS_PER_DAY = 86_400_000_000_000
_MAX_REPLY_BYTES = 1024
_STOP_POLL_MS = 50


class IndicatorEvaluator(Protocol):
    def __call__(
        self,
        bars: Sequence["Bar"],
        component: str,
        parameters: Mapping[str, int | str],
    ) -> Decimal | None:
        """Evaluate one id@version at the last closed bar, or return missing."""
        ...


@dataclass(slots=True)
class _Series:
    identifier: int
    count: int = 0
    value: Decimal | None = None


class RustIndicatorEvaluator:
    """One local subprocess, with one incremental series per member and factor."""

    def __init__(self, *, stopped: Callable[[], bool] | None = None):
        self.process: subprocess.Popen[bytes] | None = None
        self.series = {}
        self.next_id = 0
        self.stopped = stopped

    def _start(self):
        executable = os.environ.get("FINANCE_STRATEGY_BIN", "finance-strategy")
        if not executable or (
            "FINANCE_STRATEGY_BIN" in os.environ and not Path(executable).is_absolute()
        ):
            raise ResearchError(
                "indicator_backend_unavailable",
                "FINANCE_STRATEGY_BIN must be an absolute path",
            )
        try:
            guard = os.environ.get("FINANCE_JOB_GUARD_FD")
            pass_fds = () if guard is None else (int(guard),)
            if pass_fds and pass_fds[0] < 3:
                raise ValueError("Invalid job guard descriptor")
            # The helper shares the engine's open lock description, including
            # if either ancestor dies before the helper stops computing.
            process = subprocess.Popen(
                [executable, "evaluate-indicators"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                bufsize=0,
                pass_fds=pass_fds,
                env=dict(os.environ, FINANCE_INDICATOR_PARENT_PID=str(os.getpid())),
            )
            # Publish the process only when both ends are ready. The child
            # holds the inherited lease until exit, including on setup errors.
            assert process.stdin is not None and process.stdout is not None
            try:
                os.set_blocking(process.stdin.fileno(), False)
                os.set_blocking(process.stdout.fileno(), False)
            except BaseException:
                try:
                    process.kill()
                    process.wait()
                finally:
                    process.stdin.close()
                    process.stdout.close()
                raise
            self.process = process
        except (OSError, ValueError):
            raise ResearchError(
                "indicator_backend_unavailable",
                "Could not start the Rust indicator evaluator",
            ) from None

    def _check_stop(self):
        if self.stopped is not None and self.stopped():
            raise InterruptedError("Indicator evaluation stopped")

    def _transfer(self, request):
        assert self.process is not None
        assert self.process.stdin is not None and self.process.stdout is not None
        outgoing = memoryview(request)
        stdin, stdout = self.process.stdin.fileno(), self.process.stdout.fileno()
        poller = select.poll()
        poller.register(stdin, select.POLLOUT)
        timeout = _STOP_POLL_MS if self.stopped is not None else None
        while outgoing:
            self._check_stop()
            if poller.poll(timeout):
                try:
                    outgoing = outgoing[os.write(stdin, outgoing) :]
                except BlockingIOError:
                    continue
        poller.unregister(stdin)
        poller.register(stdout, select.POLLIN)
        reply = bytearray()
        while len(reply) <= _MAX_REPLY_BYTES:
            self._check_stop()
            if not poller.poll(timeout):
                continue
            try:
                chunk = os.read(stdout, _MAX_REPLY_BYTES + 1 - len(reply))
            except BlockingIOError:
                continue
            if not chunk:
                break
            reply.extend(chunk)
            if reply.endswith(b"\n") and len(reply) <= _MAX_REPLY_BYTES:
                return reply
        raise ValueError("Incomplete or oversized indicator response")

    def _request(self, request):
        self._check_stop()
        if self.process is None:
            self._start()
        try:
            frame = (json.dumps(request, allow_nan=False) + "\n").encode("utf-8")
            reply = json.loads(self._transfer(frame))
            if not isinstance(reply, dict) or reply.keys() != {"value"}:
                raise ValueError("Invalid response")
            value = reply["value"]
            if value is None:
                return None
            if isinstance(value, str) and (decimal := Decimal(value)).is_finite():
                return decimal
        except InterruptedError:
            raise
        except (OSError, ValueError, ArithmeticError):
            pass
        raise ResearchError(
            "indicator_evaluation_failed", "Rust indicator evaluation failed"
        ) from None

    def value(
        self, asset, factor, history, component, parameters, output, session_times
    ):
        by_factor = self.series.setdefault(asset, {})
        state = by_factor.get(factor)
        if state is None:
            # F2 named this same close-return algorithm before the F6 registry.
            if component == "factor.close_return@1.0.0":
                component = "indicator.close_return@1.0.0"
                parameters = {"period": parameters["lookback_sessions"]}
            state = _Series(self.next_id)
            self._request(
                {
                    "action": "start",
                    "series": state.identifier,
                    "id": component,
                    "params": dict(parameters),
                    "output": output,
                }
            )
            self.next_id += 1
            by_factor[factor] = state
        for start in range(state.count, len(history), _CHUNK_BARS):
            bars = [
                _closed_bar(bar, session_times)
                for bar in history[start : start + _CHUNK_BARS]
            ]
            state.value = self._request(
                {"action": "push", "series": state.identifier, "bars": bars}
            )
            state.count += len(bars)
        return state.value

    def release_consumed(self, asset, history, required):
        """Keep input for the slowest reachable series, including late starts."""
        if not required:
            history.clear()
            return
        series = self.series.get(asset)
        if not series or not required.issubset(series):
            return
        consumed = min(state.count for state in series.values())
        if consumed:
            del history[:consumed]
            # Counts index this Python list, not the live Rust indicator state.
            for state in series.values():
                state.count -= consumed

    def discard(self, asset):
        for state in self.series.pop(asset, {}).values():
            self._request({"action": "drop", "series": state.identifier})

    def close(self):
        if self.process is not None:
            process, self.process = self.process, None
            assert process.stdin is not None and process.stdout is not None
            if self.stopped is not None and self.stopped():
                process.kill()
            with suppress(OSError):
                process.stdin.close()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            process.stdout.close()
        self.series.clear()


def _closed_bar(bar, session_times):
    day, open_ts = session_times[bar.ts_event]
    return {
        "open_ts": str(open_ts),
        "end_ts": str(bar.ts_event),
        "trading_day": str(day),
        "open": format(bar.open.as_decimal(), "f"),
        "high": format(bar.high.as_decimal(), "f"),
        "low": format(bar.low.as_decimal(), "f"),
        "close": format(bar.close.as_decimal(), "f"),
        "volume": format(bar.volume.as_decimal(), "f"),
    }


def evaluate_indicator(
    bars: Sequence["Bar"],
    component: str,
    parameters: Mapping[str, int | str],
    *,
    output: str = "value",
) -> Decimal | None:
    """Evaluate a supplied XNYS daily prefix through the Rust indicator engine."""
    if not bars:
        return None
    # Only the standalone daily adapter needs calendar and catalog services.
    # The worker's incremental engine supplies session times directly.
    from ..core.epoch import EPOCH
    from ..data_layer.research_catalog import nyse

    schedule = nyse().schedule
    session_times = {}
    for bar in bars:
        day = date.fromordinal(EPOCH.toordinal() + bar.ts_event // _NS_PER_DAY)
        session_times[bar.ts_event] = (day, schedule.at[str(day), "open"].value)
    with closing(RustIndicatorEvaluator()) as evaluator:
        return evaluator.value(
            "", "", bars, component, parameters, output, session_times
        )
