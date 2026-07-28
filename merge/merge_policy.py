import time
from datetime import datetime

from logger import get_logger
from checkpoint import get_checkpoint, save_checkpoint
from merge_logic import get_new_events
from writer import insert_fact_policy, soft_delete_policy
from audit import insert_audit


def main():

    logger = get_logger()

    logger.info("Starting Policy Merge")

    start_time = time.time()

    inserted = 0
    updated = 0
    deleted = 0

    try:
        # Read checkpoint
        last_partition, last_offset = get_checkpoint()

        logger.info(
            f"Checkpoint partition={last_partition}, offset={last_offset}"
        )

        # Read new CDC events
        events = get_new_events(
            last_partition,
            last_offset
        )

        logger.info(
            f"Found {len(events)} new CDC events"
        )

        if not events:
            logger.info("No new events")
            return

        # Group events
        inserts = []
        deletes = []

        latest_partition = last_partition
        latest_offset = last_offset

        for event in events:

            latest_partition = event.partition
            latest_offset = event.offset

            if event.cdc_operation in ("r", "c", "u"):

                inserts.append(event)

                if event.cdc_operation == "u":
                    updated += 1
                else:
                    inserted += 1

            elif event.cdc_operation == "d":

                deletes.append(event)
                deleted += 1

        # Write inserts
        insert_fact_policy(inserts)

        # Process deletes
        for event in deletes:
            soft_delete_policy(event)

        # Save checkpoint
        save_checkpoint(
            latest_partition,
            latest_offset,
            len(events)
        )

        # Audit
        duration = round(time.time() - start_time, 2)

        insert_audit(
            inserted,
            updated,
            deleted,
            len(events),
            duration,
            "SUCCESS"
        )

        # Logging
        logger.info(f"Inserted : {inserted}")
        logger.info(f"Updated  : {updated}")
        logger.info(f"Deleted  : {deleted}")

        logger.info("Merge completed successfully")

    except Exception as e:

        duration = round(time.time() - start_time, 2)

        logger.exception(e)

        insert_audit(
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
