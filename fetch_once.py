import asyncio
import datetime
import json
import os
import sys

import httpx
from httpx_sse import aconnect_sse

SSE_URL = os.getenv("SSE_URL", "https://api.kiaofarming.com/amaterasu/listen")
DEVICE_IDS = [
    int(x.strip())
    for x in os.getenv("DEVICE_IDS", "701").split(",")
    if x.strip()
]
GAS_WEB_APP_URL = os.getenv("GAS_WEB_APP_URL", "").strip()
MAX_WAIT_SECONDS = float(os.getenv("MAX_WAIT_SECONDS", "150"))
TIMEZONE_OFFSET_HOURS = float(os.getenv("TIMEZONE_OFFSET_HOURS", "8"))
LOCAL_TZ = datetime.timezone(datetime.timedelta(hours=TIMEZONE_OFFSET_HOURS))

SENSOR_PORT_NAMES = {
    1: "空氣溫度",
    2: "空氣濕度",
    3: "光度",
    4: "大氣壓力",
    5: "土壤濕度1",
    6: "土壤溫度1",
    7: "土壤EC1",
    8: "土壤濕度2",
    9: "土壤溫度2",
    10: "土壤EC2",
}


async def fetch_one_reading(client: httpx.AsyncClient) -> dict:
    headers = {
        "Accept": "text/event-stream",
        "Content-Type": "application/json",
    }

    async with aconnect_sse(
        client, "POST", SSE_URL, headers=headers, json=DEVICE_IDS
    ) as event_source:
        async for event in event_source.aiter_sse():
            if event.event == "message" and event.data == "inited":
                print("SSE connected successfully. Waiting for first sensor update...")
            elif event.event == "updated":
                event_data = json.loads(event.data)
                sensors = event_data.get("sensors", [])
                if not sensors:
                    raise ValueError("No sensors found in the update.")

                now = datetime.datetime.now(LOCAL_TZ)
                port_values = {f"port_{i}": None for i in range(1, 11)}
                matched_count = 0
                for sensor in sensors:
                    port = sensor.get("port")
                    value = sensor.get("value")
                    if port in SENSOR_PORT_NAMES:
                        port_values[f"port_{port}"] = value
                        matched_count += 1

                print(f"Received update with {matched_count} known sensor ports.")
                return {
                    "timestamp": now.strftime("%Y-%m-%d %H:%M:%S"),
                    **port_values,
                }

    raise RuntimeError("SSE stream closed before receiving an updated event.")


async def post_to_gas(client: httpx.AsyncClient, record: dict) -> None:
    if not GAS_WEB_APP_URL:
        raise ValueError("Environment variable GAS_WEB_APP_URL is not set.")

    response = await client.post(
        GAS_WEB_APP_URL,
        json=record,
        timeout=httpx.Timeout(30.0),
        follow_redirects=True,
    )
    response.raise_for_status()
    preview = " ".join(response.text.split())[:120]
    print(f"Uploaded to Google Apps Script (HTTP {response.status_code}): {preview}")


async def main() -> None:
    dry_run = "--dry-run" in sys.argv
    if not dry_run and not GAS_WEB_APP_URL:
        raise ValueError("Missing required environment variable: GAS_WEB_APP_URL")

    async with httpx.AsyncClient(
        timeout=httpx.Timeout(30.0, read=MAX_WAIT_SECONDS)
    ) as client:
        record = await asyncio.wait_for(
            fetch_one_reading(client), timeout=MAX_WAIT_SECONDS
        )
        print(f"Collected record at {record['timestamp']}")

        if dry_run:
            print("Dry-run mode enabled: skipped HTTP POST to Google Apps Script.")
        else:
            await post_to_gas(client, record)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"Job failed: {exc}", file=sys.stderr)
        sys.exit(1)
