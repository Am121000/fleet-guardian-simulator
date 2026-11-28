"""Synthetic Bengaluru city events (stadium matches, concerts, expos, tech-park shift changes).

Everything here is SYNTHETIC: names are real venues but the schedule and attendance are invented for the demo, and
the coordinates are approximate. Events are defined relative to simulator start so a demo always has one event
active and others upcoming.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

from .messages import city_event_message

CATEGORIES = ("tech_park", "stadium", "concert", "expo")
IMPACTS = ("high", "medium", "low")


@dataclass(frozen=True)
class CityEvent:
    event_id: str
    name: str
    category: str
    venue: str
    lat: float
    lon: float
    radius_m: float
    start_offset_min: float        # relative to simulator start (negative = already started)
    duration_min: float
    expected_attendance: int
    impact: str


CATALOG: List[CityEvent] = [
    CityEvent("evt-ipl-chinnaswamy", "IPL match: RCB home game", "stadium", "M. Chinnaswamy Stadium",
              12.9788, 77.5996, 900, -20, 180, 38000, "high"),
    CityEvent("evt-concert-palace", "Evening concert", "concert", "Palace Grounds",
              13.0058, 77.5800, 800, 8, 240, 20000, "high"),
    CityEvent("evt-football-kanteerava", "Football match", "stadium", "Kanteerava Stadium",
              12.9700, 77.5930, 600, 90, 150, 15000, "medium"),
    CityEvent("evt-expo-lalbagh", "Flower show", "expo", "Lalbagh Botanical Garden",
              12.9507, 77.5848, 700, 120, 300, 25000, "medium"),
    CityEvent("evt-shift-brigade", "Shift change: Brigade Gateway", "tech_park", "Brigade Gateway",
              13.0100, 77.5550, 500, 5, 60, 7000, "medium"),
    CityEvent("evt-shift-wtc", "Shift change: World Trade Center", "tech_park", "World Trade Center Rajajinagar",
              12.9917, 77.5545, 500, 20, 60, 6000, "medium"),
    CityEvent("evt-shift-embassy-ts", "Shift change: Embassy Tech Square", "tech_park",
              "Koramangala / Embassy Tech Square cluster", 12.9352, 77.6245, 600, 35, 60, 9000, "high"),
    CityEvent("evt-shift-rmz", "Shift change: RMZ Infinity", "tech_park", "RMZ Infinity, Old Madras Road",
              12.9890, 77.6490, 500, 50, 60, 5000, "low"),
]


class EventSchedule:
    def __init__(self, start_ts: float, catalog: Optional[List[CityEvent]] = None):
        self.start_ts = start_ts
        self.catalog = list(CATALOG if catalog is None else catalog)

    def start_of(self, ev: CityEvent) -> float:
        return self.start_ts + ev.start_offset_min * 60.0

    def end_of(self, ev: CityEvent) -> float:
        return self.start_of(ev) + ev.duration_min * 60.0

    def active(self, now: float) -> List[CityEvent]:
        return [e for e in self.catalog if self.start_of(e) <= now < self.end_of(e)]

    def upcoming(self, now: float) -> List[CityEvent]:
        return sorted((e for e in self.catalog if self.start_of(e) > now), key=self.start_of)

    def messages(self, now: float) -> List[dict]:
        return [city_event_message(e, self.start_of(e), self.end_of(e), now) for e in self.catalog]
