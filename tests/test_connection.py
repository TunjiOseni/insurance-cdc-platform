from checkpoint import get_checkpoint, save_checkpoint

partition, offset = get_checkpoint()

print("Current checkpoint")
print(partition, offset)

save_checkpoint(
    partition,
    offset,
    0
)

print("Checkpoint saved successfully.")
