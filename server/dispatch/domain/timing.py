"""Позначки монотонного годинника запиту в черзі (DPC О1.5)."""

from dataclasses import dataclass


@dataclass
class Timing:
    """arrived → started → finished → first_read; first_read — перша видача кінцевого стану через GET."""

    arrived: float
    started: float | None = None
    finished: float | None = None
    first_read: float | None = None

    def intervals_ms(self) -> dict[str, float | None]:
        def span(a: float | None, b: float | None) -> float | None:
            return round((b - a) * 1000, 1) if a is not None and b is not None else None

        return {
            "queue_wait": span(self.arrived, self.started),
            "processing": span(self.started, self.finished),
            "delivery_wait": span(self.finished, self.first_read),
            "total": span(self.arrived, self.first_read),
        }

    def ordered(self) -> bool:
        marks = [m for m in (self.arrived, self.started, self.finished, self.first_read) if m is not None]
        return marks == sorted(marks)
