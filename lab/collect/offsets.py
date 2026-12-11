"""Which Kafka offsets are safe to commit.

Tasks of one partition finish out of order (a slow page next to fast ones). An offset may be committed only when
every task before it is finished, or a crash would lose the unfinished ones. So: commit the lowest unfinished
offset. After a crash the new owner of the partition starts there, redoes a few finished tasks, and the sink's
deduplication absorbs the repeats: nothing lost, nothing stored twice.
"""
import heapq


class OffsetTracker:
    def __init__(self):
        self._pending: dict = {}   # tp -> heap of offsets started and not finished
        self._done: dict = {}      # tp -> set of finished offsets still above the lowest pending one
        self._high: dict = {}      # tp -> highest offset seen + 1

    def start(self, tp, offset: int):
        heapq.heappush(self._pending.setdefault(tp, []), offset)
        self._high[tp] = max(self._high.get(tp, 0), offset + 1)

    def finish(self, tp, offset: int):
        self._done.setdefault(tp, set()).add(offset)

    def committable(self) -> dict:
        """{tp: offset to commit} for partitions that moved forward."""
        out = {}
        for tp, heap in self._pending.items():
            done = self._done.get(tp, set())
            moved = False
            while heap and heap[0] in done:
                done.discard(heapq.heappop(heap))
                moved = True
            if moved:
                out[tp] = heap[0] if heap else self._high[tp]
        return out

    def in_flight(self, tp) -> int:
        return len(self._pending.get(tp, [])) - len(self._done.get(tp, set()))

    def forget(self, tps):
        for tp in tps:
            self._pending.pop(tp, None)
            self._done.pop(tp, None)
            self._high.pop(tp, None)
