"""Measure catalog registration, consumer traversal and license propagation offline."""

from statistics import median
from time import process_time
from timeit import repeat

from fertile_finance.core.object_ref import CatalogIndex, ObjectRef
from test_research_data_contracts import _digest, _make_envelope


def benchmark(size: int) -> None:
    root = ObjectRef("study_run", "source", 1, _digest("source"))
    outputs = tuple(
        ObjectRef("factor_panel", f"p{i:06}", 1, _digest(str(i))) for i in range(size)
    )
    envelopes = [_make_envelope(root, outputs=outputs, review_state="revoked")]
    envelopes.extend(_make_envelope(ref) for ref in outputs)
    index = CatalogIndex(envelopes)

    def consumers():
        return index.reverse_consumers(root, transitive=True)

    assert consumers() == outputs
    assert index.detect_revoked_or_expired_licenses() == (*outputs, root)
    for name, action in (
        ("build", lambda: CatalogIndex(envelopes)),
        ("consumers", consumers),
        ("revocation", index.detect_revoked_or_expired_licenses),
    ):
        elapsed = median(repeat(action, number=1, repeat=5, timer=process_time))
        print(f"{name} outputs={size} median_cpu={elapsed * 1000:.3f}ms")


if __name__ == "__main__":
    for count in (500, 1000, 2000):
        benchmark(count)
