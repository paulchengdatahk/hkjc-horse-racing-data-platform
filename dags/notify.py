"""Discord notifications for the HKJC pipeline.

Posts a short message to the Discord webhook from the environment.
The webhook URL comes ONLY from the .env file (DISCORD_WEBHOOK_URL).
When it is empty, everything is a no-op and the caller just logs —
so the DAG runs fine on a machine where no webhook has been set up yet.
Never paste a webhook URL in chat or in code.
"""
import json
import logging
import os
import urllib.request

log = logging.getLogger(__name__)


def webhook_url():
    return os.environ.get("DISCORD_WEBHOOK_URL", "").strip()


def send_discord(message):
    """Post `message` to Discord. Returns True if sent, False if disabled/failed."""
    url = webhook_url()
    if not url:
        log.info("Discord disabled (DISCORD_WEBHOOK_URL empty): %s", message)
        return False
    payload = json.dumps({"content": message}).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json",
                 "User-Agent": "HKJC-Pipeline/1.0 (Airflow notify)"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            log.info("Discord notified (HTTP %s): %s", resp.status, message)
            return True
    except Exception as exc:  # noqa: BLE001 - notification must never crash the DAG
        log.warning("Discord notify failed: %s (message was: %s)", exc, message)
        return False


def notify_task_failure(context):
    dag_id = context["dag"].dag_id
    task_id = context["task_instance"].task_id
    ds = context.get("ds", "?")
    send_discord(
        f":x: HKJC pipeline FAILED — dag `{dag_id}`, task `{task_id}`, date {ds}. "
        "Check the Airflow logs; the day was left partial, not silently skipped."
    )


def notify_dag_success(context):
    dag_id = context["dag"].dag_id
    ds = context.get("ds", "?")
    send_discord(f":white_check_mark: HKJC pipeline succeeded — dag `{dag_id}`, date {ds}.")
