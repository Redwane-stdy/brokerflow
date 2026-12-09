"""
brokerflow bench — compare Kafka vs RabbitMQ latency & throughput.

Usage:
    python benchmark.py --broker kafka --n 10000 --concurrency 10
    python benchmark.py --broker rabbitmq --n 10000 --concurrency 10
    python benchmark.py --compare --n 10000
"""

import asyncio
import argparse
import os
import statistics
import time
from dataclasses import dataclass
from typing import Literal

from rich.console import Console
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, BarColumn, TaskProgressColumn, TimeElapsedColumn
from rich import print as rprint

console = Console()


@dataclass
class BenchResult:
    broker: str
    n: int
    concurrency: int
    duration_s: float
    throughput: float        # msg/s
    latencies: list[float]   # ms

    @property
    def avg_ms(self) -> float:
        return statistics.mean(self.latencies)

    @property
    def p50_ms(self) -> float:
        return statistics.median(self.latencies)

    @property
    def p99_ms(self) -> float:
        s = sorted(self.latencies)
        return s[int(len(s) * 0.99)]

    @property
    def p999_ms(self) -> float:
        s = sorted(self.latencies)
        return s[int(len(s) * 0.999)]


async def run_bench(broker: str, n: int, concurrency: int, topic: str = "bench") -> BenchResult:
    os.environ["BROKER"] = broker
    from brokerflow import Producer, MetricsCollector

    metrics = MetricsCollector(broker=broker)
    latencies: list[float] = []
    sem = asyncio.Semaphore(concurrency)

    async def publish_one(p: "Producer", i: int) -> None:
        async with sem:
            lat = await p.publish(topic, {"seq": i, "broker": broker})
            latencies.append(lat)

    with Progress(
        SpinnerColumn(),
        "[progress.description]{task.description}",
        BarColumn(),
        TaskProgressColumn(),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task(f"[cyan]{broker}[/cyan] — publishing {n:,} messages…", total=n)

        async with Producer(metrics=metrics) as p:
            t0 = time.perf_counter()
            batch_size = 500
            for start in range(0, n, batch_size):
                end = min(start + batch_size, n)
                await asyncio.gather(*[publish_one(p, i) for i in range(start, end)])
                progress.update(task, advance=end - start)
            duration = time.perf_counter() - t0

    return BenchResult(
        broker=broker,
        n=n,
        concurrency=concurrency,
        duration_s=duration,
        throughput=n / duration,
        latencies=latencies,
    )


def print_result(r: BenchResult) -> None:
    table = Table(title=f"[bold]{r.broker.upper()}[/bold] — {r.n:,} messages, concurrency={r.concurrency}", show_header=True)
    table.add_column("Metric", style="dim")
    table.add_column("Value", justify="right")

    table.add_row("Duration",      f"{r.duration_s:.2f} s")
    table.add_row("Throughput",    f"[green]{r.throughput:,.0f}[/green] msg/s")
    table.add_row("Latency avg",   f"{r.avg_ms:.2f} ms")
    table.add_row("Latency p50",   f"{r.p50_ms:.2f} ms")
    table.add_row("Latency p99",   f"[yellow]{r.p99_ms:.2f}[/yellow] ms")
    table.add_row("Latency p99.9", f"[red]{r.p999_ms:.2f}[/red] ms")

    console.print(table)


def print_comparison(kafka: BenchResult, rabbit: BenchResult) -> None:
    table = Table(title=f"Kafka vs RabbitMQ — {kafka.n:,} messages", show_header=True)
    table.add_column("Metric",        style="dim")
    table.add_column("Kafka",         justify="right", style="purple")
    table.add_column("RabbitMQ",      justify="right", style="blue")
    table.add_column("Winner",        justify="center")

    def winner(k_val: float, r_val: float, lower_is_better: bool = True) -> str:
        if lower_is_better:
            return "🟣 Kafka" if k_val < r_val else "🔵 RabbitMQ"
        return "🟣 Kafka" if k_val > r_val else "🔵 RabbitMQ"

    table.add_row("Throughput msg/s",
        f"{kafka.throughput:,.0f}", f"{rabbit.throughput:,.0f}",
        winner(kafka.throughput, rabbit.throughput, lower_is_better=False))
    table.add_row("Latency avg ms",
        f"{kafka.avg_ms:.2f}", f"{rabbit.avg_ms:.2f}",
        winner(kafka.avg_ms, rabbit.avg_ms))
    table.add_row("Latency p99 ms",
        f"{kafka.p99_ms:.2f}", f"{rabbit.p99_ms:.2f}",
        winner(kafka.p99_ms, rabbit.p99_ms))
    table.add_row("Latency p99.9 ms",
        f"{kafka.p999_ms:.2f}", f"{rabbit.p999_ms:.2f}",
        winner(kafka.p999_ms, rabbit.p999_ms))

    console.print(table)
    console.print("\n[bold]Interpretation:[/bold]")
    if kafka.throughput > rabbit.throughput:
        ratio = kafka.throughput / rabbit.throughput
        console.print(f"  Kafka is [green]{ratio:.1f}x faster[/green] in throughput on this run.")
    else:
        ratio = rabbit.throughput / kafka.throughput
        console.print(f"  RabbitMQ is [green]{ratio:.1f}x faster[/green] in throughput on this run.")


async def main() -> None:
    parser = argparse.ArgumentParser(description="brokerflow bench — Kafka vs RabbitMQ benchmark")
    parser.add_argument("--broker", choices=["kafka", "rabbitmq"], default="kafka")
    parser.add_argument("--n", type=int, default=10_000, help="Number of messages")
    parser.add_argument("--concurrency", type=int, default=50, help="Concurrent publishers")
    parser.add_argument("--compare", action="store_true", help="Run both brokers and compare")
    args = parser.parse_args()

    console.rule("[bold]brokerflow bench[/bold]")

    if args.compare:
        rprint("[cyan]Running Kafka…[/cyan]")
        kafka_result = await run_bench("kafka", args.n, args.concurrency)
        rprint("[blue]Running RabbitMQ…[/blue]")
        rabbit_result = await run_bench("rabbitmq", args.n, args.concurrency)
        print_comparison(kafka_result, rabbit_result)
    else:
        result = await run_bench(args.broker, args.n, args.concurrency)
        print_result(result)


if __name__ == "__main__":
    asyncio.run(main())