"""Keep the collector bridge import and direct script entry point."""

from pathlib import Path
import signal
import sys

if __name__ == "__main__" and sys.argv[1:2] == ["--managed"]:
    # Supervisors signal the entire group. The collector owns the last batch
    # and closes stdin after its acknowledgement. Parent death also closes it.
    del sys.argv[1]
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fertile_finance.data_layer import collector_store as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
