"""Seeded fault schedule generation independent from the system under test."""

from dataclasses import dataclass
import random


@dataclass(frozen=True)
class Fault:
    step: int
    kind: str
    target: int | None = None


# cluster.go sets ElectionTick to 3 + a per-node stagger, so the shortest timeout is 3
# ticks without leader contact. MIN_WINDOW sits above that.
MIN_WINDOW = 4
MAX_WINDOW = 10


def schedule(seed: int, kinds: list[str], steps: int, nodes: int = 3) -> list[Fault]:
    """Generates the same fault decisions for the same seed and configuration.

    Each fault is a window, one target isolated for MIN_WINDOW..MAX_WINDOW steps. A
    one-step isolation reconnects before any election timer fires and never reaches the
    election-safety paths (Figure 8, pre-vote).
    """
    rng = random.Random(seed)
    if not kinds:
        return []

    faults: list[Fault] = []
    step = 0
    while step < steps:
        if rng.random() < 0.25:
            kind = rng.choice(kinds)
            target = rng.randrange(nodes)
            window = min(rng.randint(MIN_WINDOW, MAX_WINDOW), steps - step)
            for offset in range(window):
                faults.append(Fault(step + offset, kind, target))
            step += window
        else:
            step += 1
    return faults
