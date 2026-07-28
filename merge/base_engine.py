from checkpoint import get_checkpoint, save_checkpoint
from logger import get_logger

logger = get_logger()


class BaseMergeEngine:

    def __init__(self, pipeline_name):
        self.pipeline_name = pipeline_name

    def read_events(self):
        raise NotImplementedError

    def write_events(self, events):
        raise NotImplementedError

    def process_events(self, events):
        raise NotImplementedError

    def run(self):

        logger.info(f"Starting {self.pipeline_name}")

        partition, offset = get_checkpoint()

        events = self.read_events(partition, offset)

        if not events:
            logger.info("No events found.")
            return

        processed_events = self.process_events(events)

        self.write_events(processed_events)

        last_event = events[-1]

        save_checkpoint(
            last_event.partition,
            last_event.offset,
            len(events)
        )

        logger.info(f"{self.pipeline_name} completed.")
