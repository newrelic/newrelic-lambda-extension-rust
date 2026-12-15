import logging
from typing import Any

logging.getLogger().setLevel(logging.INFO)


def lambda_handler(event: Any, context: Any) -> dict[str, bool]:
    logging.info("rie-test handler invoked")
    return {"ok": True}
