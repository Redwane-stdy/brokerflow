"""
Live dashboard — streams metrics via WebSocket.

Run: uvicorn dashboard.main:app --reload
Then open: http://localhost:8000
"""

import asyncio
import dataclasses
import json
import os
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

from brokerflow.metrics import MetricsCollector

app = FastAPI(title="brokerflow dashboard")

# Shared metrics instances (one per broker for the demo)
_metrics: dict[str, MetricsCollector] = {
    "kafka": MetricsCollector(broker="kafka"),
    "rabbitmq": MetricsCollector(broker="rabbitmq"),
}
_active_broker = os.getenv("BROKER", "kafka")


@app.get("/", response_class=HTMLResponse)
async def root() -> HTMLResponse:
    html = (Path(__file__).parent / "static" / "index.html").read_text()
    return HTMLResponse(html)


@app.websocket("/ws/metrics")
async def metrics_ws(ws: WebSocket) -> None:
    await ws.accept()
    try:
        while True:
            snapshots = {}
            for name, collector in _metrics.items():
                snap = collector.snapshot()
                snapshots[name] = dataclasses.asdict(snap)
            await ws.send_text(json.dumps({"active": _active_broker, "metrics": snapshots}))
            await asyncio.sleep(0.5)
    except WebSocketDisconnect:
        pass


@app.post("/sim/{broker}/start")
async def start_simulation(broker: str, n: int = 500) -> dict:
    """Trigger a simulation burst for the given broker."""
    global _active_broker
    if broker not in _metrics:
        return {"error": "unknown broker"}
    _active_broker = broker
    _metrics[broker].reset()
    asyncio.create_task(_simulate(broker, n))
    return {"status": "started", "broker": broker, "n": n}


async def _simulate(broker: str, n: int) -> None:
    """Simulate publish + consume traffic and populate metrics."""
    import random
    collector = _metrics[broker]
    base_lat = 1.2 if broker == "kafka" else 0.8
    for i in range(n):
        # Simulate realistic latency distributions
        lat = abs(random.gauss(base_lat, base_lat * 0.3)) + random.uniform(0, 0.5)
        collector.record_publish(lat)
        if random.random() > 0.05:  # 5% lag simulation
            collector.record_consume()
        await asyncio.sleep(0.01)