# brokerflow: one producer/consumer API for Kafka and RabbitMQ

Write your producers and consumers once, then switch between **Kafka** and **RabbitMQ** with one environment
variable. brokerflow also ships a command-line benchmark that measures throughput and latency percentiles for each
broker, and a live dashboard.

```python
from brokerflow import Producer, Consumer

async with Producer() as p:                      # BROKER=kafka or BROKER=rabbitmq
    latency_ms = await p.publish("orders", {"id": 1, "amount": 99.9})

async def handle(msg: dict) -> None:
    print(msg)

async with Consumer() as c:
    await c.subscribe("orders", handle)
```

Status: **v0.1, early stage.** The library, the benchmark and the dashboard are written; benchmark results and
automated tests are not published yet (see [Roadmap](#roadmap)).

## How it works

```
Producer / Consumer        ← the API you use, chosen with BROKER
        │
BrokerBackend (abstract)   ← connect · disconnect · publish (returns latency in ms) · subscribe
   ├── KafkaBackend        ← aiokafka
   └── RabbitMQBackend     ← aio-pika, durable queues, persistent messages
        │
MetricsCollector           ← rolling window of the last 1,000 messages:
                             throughput (msg/s over 5 s), latency avg / p99 / min / max, consumer lag
```

Everything is asynchronous (`asyncio`). Each `publish` call returns its own latency in milliseconds, so latency is
measured per message, not averaged by the broker client.

## Configuration

| Variable | Default | Used by |
|---|---|---|
| `BROKER` | `kafka` | `kafka` or `rabbitmq` |
| `KAFKA_SERVERS` | `localhost:9092` | Kafka backend |
| `CONSUMER_GROUP` | `brokerflow` | Kafka consumer group |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost/` | RabbitMQ backend |

## Run it

Requirements: Python 3.10+ and Docker.

```bash
docker compose up -d                 # Kafka on 9092, RabbitMQ on 5672 (management UI on 15672)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### Benchmark

```bash
python benchmark.py --broker kafka --n 10000 --concurrency 50
python benchmark.py --broker rabbitmq --n 10000 --concurrency 50
python benchmark.py --compare --n 10000              # runs both and prints a side-by-side table
```

It publishes N messages with a bounded number of concurrent publishers (in batches of 500) and reports:
duration, **throughput** (msg/s), and **latency avg, p50, p99 and p99.9** (ms).

### Dashboard

```bash
uvicorn dashboard.main:app --reload    # then open http://localhost:8000
```

A web page updated twice a second over a WebSocket, with Kafka and RabbitMQ side by side.

> **Note:** the dashboard currently runs on **simulated traffic** (random latencies drawn by
> `dashboard/main.py`) to demonstrate the display. It is not yet wired to the real producers.

## Methodology caveat

The two backends do not yet measure the same thing:

- **Kafka:** `publish` waits for the broker's acknowledgement (`send_and_wait`), so the latency includes the
  round trip to the broker.
- **RabbitMQ:** `publish` returns once the message is handed to the client library, without publisher confirms,
  so the latency does not include the broker's acknowledgement.

A fair comparison needs publisher confirms enabled on RabbitMQ (or the same fire-and-forget mode on both). This is
the first item of the roadmap, and why no comparison results are published yet.

## Roadmap

- [ ] Enable RabbitMQ publisher confirms so both brokers measure acknowledged latency.
- [ ] Publish benchmark results (hardware, message size, concurrency, repeated runs) in this README.
- [ ] Wire the dashboard to real `MetricsCollector` instances instead of simulated traffic.
- [ ] Integration tests with testcontainers (Kafka and RabbitMQ in Docker).
- [ ] Example applications: IoT simulation, log aggregation, trading alerts.

## Project structure

```
brokerflow/
├── __init__.py          Producer, Consumer, MetricsCollector
├── producer.py          unified producer (backend chosen from BROKER)
├── consumer.py          unified consumer
├── metrics.py           rolling metrics and snapshots
└── backends/
    ├── base.py          abstract BrokerBackend interface
    ├── kafka.py         aiokafka implementation
    └── rabbitmq.py      aio-pika implementation
benchmark.py             command-line benchmark
dashboard/               FastAPI + WebSocket dashboard
docker-compose.yml       Kafka (KRaft mode) and RabbitMQ
```
