from pathlib import Path

STATE_DIR = Path(__file__).resolve().parent.parent / "state"
STATE_FILE = STATE_DIR / "last_policy_id.txt"


def get_last_policy_id():
    """
    Read the last processed PolicyID.
    """
    STATE_DIR.mkdir(exist_ok=True)

    if not STATE_FILE.exists():
        STATE_FILE.write_text("0")

    return int(STATE_FILE.read_text().strip())


def save_last_policy_id(policy_id):
    """
    Save the latest processed PolicyID.
    """
    STATE_FILE.write_text(str(policy_id))
