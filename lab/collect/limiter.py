"""Per-source request pacing that adapts to the site.

- Starts slow and speeds up while requests succeed (additive increase).
- Halves its speed on a 429 or a block, and pauses for Retry-After or the block's cooldown (multiplicative decrease).
- After a block it remembers a ceiling just under the speed that caused it, so it does not walk into the same
  block again and again; the ceiling rises slowly, in case the site became more tolerant.
"""
import asyncio
import time


class Limiter:
    def __init__(self, start: float, max_rate: float, min_rate: float = 0.5, step: float = 1.0,
                 ceiling_growth_per_min: float = 0.02):
        self.rate = start
        self.max_rate = max_rate
        self.min_rate = min_rate
        self.step = step
        self.ceiling = max_rate
        self.ceiling_growth = ceiling_growth_per_min
        self._next = 0.0
        self._paused_until = 0.0
        self._ok_since_raise = 0
        self._ceiling_set_at = time.monotonic()
        self.blocks = 0
        self.throttles = 0

    async def acquire(self):
        while True:
            now = time.monotonic()
            if now < self._paused_until:
                await asyncio.sleep(self._paused_until - now)
                continue
            slot = max(now, self._next)
            self._next = slot + 1.0 / self.rate
            if slot > now:
                await asyncio.sleep(slot - now)
            return

    def _grow_ceiling(self):
        minutes = (time.monotonic() - self._ceiling_set_at) / 60
        if self.ceiling < self.max_rate and minutes > 0:
            self.ceiling = min(self.max_rate, self.ceiling * (1 + self.ceiling_growth) ** minutes)
            self._ceiling_set_at = time.monotonic()

    def on_success(self):
        self._ok_since_raise += 1
        if self._ok_since_raise >= max(1, int(self.rate)):  # about once per second of traffic
            self._ok_since_raise = 0
            self._grow_ceiling()
            self.rate = min(self.ceiling, self.rate + self.step)

    # A 429 or a block reaches every request already in flight. Only the first one of an episode slows the pace:
    # counted 60 times, one block once took the pace down to the floor (found in the first full run).
    def on_throttle(self, retry_after: float):
        if self.paused():
            return
        self.throttles += 1
        self.rate = max(self.min_rate, self.rate * 0.5)
        self._paused_until = time.monotonic() + retry_after

    def on_block(self, cooldown: float):
        if self.paused():
            return
        self.blocks += 1
        self.ceiling = max(self.min_rate, self.rate * 0.8)
        self._ceiling_set_at = time.monotonic()
        self.rate = max(self.min_rate, self.rate * 0.5)
        self._paused_until = time.monotonic() + cooldown

    def learned(self) -> dict | None:
        """The ceiling learned from blocks, to share with the worker that takes over this source."""
        if self.blocks == 0 and self.ceiling >= self.max_rate:
            return None
        return {"ceiling": self.ceiling, "at": time.time() - (time.monotonic() - self._ceiling_set_at)}

    def adopt(self, learned: dict):
        """Start from a ceiling another worker learned (grown for the time since, as if learned here)."""
        age = max(0.0, time.time() - learned["at"])
        self.ceiling = min(self.max_rate, learned["ceiling"])
        self._ceiling_set_at = time.monotonic() - age
        self._grow_ceiling()
        self.rate = min(self.rate, self.ceiling)

    def paused(self) -> bool:
        return time.monotonic() < self._paused_until
