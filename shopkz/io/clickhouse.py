import requests
from shopkz.config import CFG


def ch_exec(sql: str) -> str:
    """DDL/DML в ClickHouse по HTTP (с Driver)."""
    r = requests.post(f"http://{CFG.ch_host}:8123/", data=sql.encode(),
                      auth=(CFG.ch_user, CFG.ch_password), timeout=120)
    r.raise_for_status()
    return r.text
