"""Disorder injection for the replay (simulated network jitter, E3).

The historical replay is perfectly ordered, so no row is ever late for the watermark. With
disorder, a random fraction of the trades (seeded RNG) is held back by a random delay of
up to max_ms of event time: a held trade is sent just before the first trade whose event
time is past its release time (or at the end of the replay). The event time carried by the
message is unchanged, so the trade arrives late, as after a network delay.
"""
import heapq
import random
from collections.abc import Iterable, Iterator


def with_disorder(rows: Iterable[dict], fraction: float, max_ms: float,
                  seed: int = 42) -> Iterator[tuple[int, dict]]:
    """Yield (send_event_us, row) in sending order. send_event_us is the event time at
    which the row is sent (its own time_us, or the time of the trade that releases it); the
    replay clock paces on it. fraction = 0 gives the rows unchanged and in order."""
    if not 0 <= fraction <= 1 or max_ms < 0:
        raise ValueError("fraction must be in [0, 1] and max_ms >= 0")
    rng = random.Random(seed)
    held: list[tuple[int, int, dict]] = []          # (release_us, sequence, row)
    sequence = 0
    for row in rows:
        now = row["time_us"]
        while held and held[0][0] <= now:
            yield now, heapq.heappop(held)[2]
        if fraction and rng.random() < fraction:
            delay_us = int(rng.uniform(0, max_ms) * 1000)
            heapq.heappush(held, (now + delay_us, sequence, row))
            sequence += 1
        else:
            yield now, row
    while held:
        release_us, _, row = heapq.heappop(held)
        yield release_us, row
