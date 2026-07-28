from merge_logic import get_new_events

rows = get_new_events(0, 0)

print("Rows:", len(rows))

for row in rows[:5]:
    print(row)
