"""Home Assistant Assist integration for Siri Remote audio."""

import getpass
import json
import queue
import threading
import time
from urllib.parse import urlsplit

import websocket


class Assist:
    def __init__(self):
        url = input(
            "Home Assistant URL [http://homeassistant.local:8123]: "
        ).strip() or "http://homeassistant.local:8123"

        parts = urlsplit(url)

        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError("Invalid Home Assistant URL")

        scheme = "wss" if parts.scheme == "https" else "ws"
        self.url = f"{scheme}://{parts.netloc}/api/websocket"

        self.token = getpass.getpass("Home Assistant access token: ")
        self.pipeline_name = "Siri Remote"

        self.jobs = queue.Queue(maxsize=2)

        threading.Thread(
            target=self._worker,
            daemon=True
        ).start()

        print("Home Assistant Assist ready.", flush=True)

    def submit(self, pcm):
        """Queue audio without blocking Bluetooth capture."""
        if not pcm:
            return

        try:
            self.jobs.put_nowait(pcm)
        except queue.Full:
            print("Assist busy; recording discarded.", flush=True)

    def _worker(self):
        while True:
            pcm = self.jobs.get()

            try:
                started = time.monotonic()
                text = self.transcribe(pcm)
                elapsed = time.monotonic() - started

                print(
                    f"TRANSCRIPTION: {text} ({elapsed:.2f}s)",
                    flush=True
                )

            except Exception as exc:
                print(
                    f"Assist failed: {type(exc).__name__}",
                    flush=True
                )

            finally:
                self.jobs.task_done()

    def transcribe(self, pcm):
        ws = websocket.create_connection(
            self.url,
            timeout=30
        )

        def send(message):
            ws.send(json.dumps(message))

        def receive():
            return json.loads(ws.recv())

        try:
            if receive()["type"] != "auth_required":
                raise RuntimeError("Unexpected authentication response")

            send({
                "type": "auth",
                "access_token": self.token
            })

            if receive()["type"] != "auth_ok":
                raise RuntimeError("Authentication failed")

            send({
                "id": 1,
                "type": "assist_pipeline/pipeline/list"
            })

            response = receive()

            if not response.get("success"):
                raise RuntimeError("Pipeline lookup failed")

            pipelines = response["result"]["pipelines"]

            pipeline = next(
                (
                    p for p in pipelines
                    if p["name"] == self.pipeline_name
                ),
                None
            )

            if pipeline is None:
                raise RuntimeError("Siri Remote assistant not found")

            send({
                "id": 2,
                "type": "assist_pipeline/run",
                "pipeline": pipeline["id"],
                "start_stage": "stt",
                "end_stage": "stt",
                "input": {"sample_rate": 16000}
            })

            text = ""
            deadline = time.monotonic() + 60

            while time.monotonic() < deadline:
                message = receive()

                if message.get("type") == "result":
                    if not message.get("success"):
                        raise RuntimeError("Pipeline request failed")
                    continue

                if message.get("type") != "event":
                    continue

                event = message["event"]
                kind = event["type"]
                data = event.get("data") or {}

                if kind == "run-start":
                    handler = data["runner_data"]["stt_binary_handler_id"]
                    prefix = bytes([handler])

                    for offset in range(0, len(pcm), 3200):
                        ws.send_binary(
                            prefix + pcm[offset:offset + 3200]
                        )

                    ws.send_binary(prefix)

                elif kind == "stt-end":
                    text = data["stt_output"]["text"].strip()

                elif kind == "error":
                    raise RuntimeError("Assist pipeline error")

                elif kind == "run-end":
                    return text

            raise TimeoutError("Assist pipeline timed out")

        finally:
            ws.close()
