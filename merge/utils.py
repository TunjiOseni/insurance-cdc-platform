from typing import List, Dict
from models import PolicyEvent


def keep_latest_event(events: List[PolicyEvent]) -> List[PolicyEvent]:
    """
    Keep only the latest Kafka event for each PolicyID.
    """

    latest: Dict[int, PolicyEvent] = {}

    for event in events:
        latest[event.PolicyID] = event

    return sorted(
        latest.values(),
        key=lambda e: (e.partition, e.offset)
    )
