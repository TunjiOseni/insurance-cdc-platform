from base_engine import BaseMergeEngine
from merge_logic import get_new_events
from writer import insert_fact_policy
from utils import keep_latest_event


class PolicyMergeEngine(BaseMergeEngine):

    def __init__(self):
        super().__init__("policy_merge")

    def read_events(self, partition, offset):
        return get_new_events(partition, offset)

    def process_events(self, events):

        events = keep_latest_event(events)

        return [
            e
            for e in events
            if e.cdc_operation in ("c", "u")
        ]

    def write_events(self, events):
        insert_fact_policy(events)
