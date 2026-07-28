from checkpoint import get_checkpoint, save_checkpoint
from merge_logic import get_new_events
from writer import(insert_fact_policy, soft_delete_policy)
from logger import get_logger
import time
from datetime import datetime
import logging
import audit



logger = get_logger()


def main():

    start_time = time.time()

    inserted = 0
    updated = 0
    deleted = 0

    logger.info("Starting Policy Merge")

    last_partition, last_offset = get_checkpoint()

    logger.info(
        f"Checkpoint: partition={last_partition}, offset={last_offset}"
    )

    try:
        client = get_client()
        checkpoint = get_checkpoint(client)
        events = get_new_events(client, checkpoint)
        
        logging.info(f"Found {len(events)} new CDC events")

        events = get_new_events(last_partition, last_offset)

        logger.info(f"Found {len(events)} new CDC events")

        if not events:
            logger.info("No new events found")

        return

inserts = []
latest_partition = last_partition
latest_offset = last_offset

insert_events = []
update_events = []
delete_events = []

    for event in events:
        
        latest_partition = event.partition
        latest_offset = event.offset

        if event.cdc_operation in ("r","c"):
            insert_policy(client,event)
            inserted += 1

        elif event.cdc_operation ="u":
            update_policy(client,event)
            updated += 1

        elif event.cdc_operation == "d":
            #logger.info(f"Soft deleting PolicyID={event.PolicyID}")
            delete_policy(client,event.PolicyID)
            deleted += 1

    update_checkpoint(
    client,
    last_partition,
    last_offset,
    len(events)
)

    insert_fact_policy(inserts)

    save_checkpoint(
        latest_partition,
        latest_offset,
        len(events)
    )

    logger.info(
        f"Inserted {len(inserts)} rows"
    )

    logger.info("Merge completed successfully")

except Exception as e:

    duration = round(time.time() - start_time, 2)

    logging.exception(e)

    insert_audit(
        client,
        inserted,
        updated,
        deleted,
        0,
        duration,
        "FAILED",
        str(e)
    )

    raise


if __name__ == "__main__":
    main()
