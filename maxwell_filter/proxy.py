"""
Token-saving proxy engine for Maxwell Filter.

This module intentionally focuses on the first Maxwell product: blocking
requests that should not reach expensive LLM backends. Compute pricing,
receipts, settlement, P2P, and TEE concepts live in Maxwell Meter.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
from typing import Any, AsyncGenerator

from .backends import Backend, get_backend
from .filters import BloomFilter, entropy_gate, regex_gate, repetition_gate
from .models import Decision, FunnelStats, Task
from .qos import ClientBucketManager, TokenBucket

__all__ = ["PruningProxy", "TokenBucket"]

logger = logging.getLogger("maxwell_filter.proxy")


class PruningProxy:
    """Async LLM request filter with QoS, heuristic pruning, and backend streaming."""

    def __init__(
        self,
        stats: FunnelStats | None = None,
        worker_count: int = 1,
        backend_url: str = "",
        backend_type: str = "ollama",
        backend: Backend | None = None,
        **_: object,
    ) -> None:
        self.backend_url = backend_url
        self.backend_type = backend_type
        self.backend = backend
        self.stats = stats or FunnelStats()
        self.worker_count = max(1, worker_count)
        self.input_queue: asyncio.Queue[Task] = asyncio.Queue(maxsize=1000)
        self.output_queue: asyncio.Queue[Task] = asyncio.Queue(maxsize=1000)
        self.log_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=2000)
        self._shutdown = asyncio.Event()

        self.bloom = BloomFilter(capacity=10_000, fp_rate=0.01)
        self.rules: list[re.Pattern[str]] = []
        self.entropy_low = 1.0
        self.entropy_high = 4.5

        self._high_load_start: float | None = None
        self._circuit_break_threshold = 0.9
        self._circuit_break_duration = 2.0
        self._circuit_recover_threshold = 0.4

        self.bucket_manager = ClientBucketManager(
            capacity=5.0, fill_rate=1.0, max_buckets=10_000,
        )
        self._last_config_mtime: float = 0.0

    @property
    def is_running(self) -> bool:
        return not self._shutdown.is_set()

    def shutdown(self) -> None:
        self._shutdown.set()

    async def reload_rules(self, config_path: str) -> bool:
        """Hot-load blacklist and regex rules from JSON."""
        try:
            if not await asyncio.to_thread(os.path.exists, config_path):
                return False
            mtime = await asyncio.to_thread(os.path.getmtime, config_path)
            if mtime <= self._last_config_mtime:
                return False

            def _load_json() -> dict[str, Any]:
                with open(config_path, "r") as f:
                    return json.load(f)

            config = await asyncio.to_thread(_load_json)

            new_bloom = BloomFilter(capacity=10_000, fp_rate=0.01)
            blacklist = config.get("blacklist", [])
            for item in blacklist:
                new_bloom.add(item)

            regex_rules = config.get("regex_rules", config.get("patterns", []))
            new_rules = [re.compile(r) for r in regex_rules]

            self.bloom = new_bloom
            self.rules = new_rules
            self._last_config_mtime = mtime
            logger.info(
                "Rules reloaded: %d blacklist, %d regex rules",
                len(blacklist), len(new_rules),
            )
            return True
        except json.JSONDecodeError as exc:
            logger.error("Invalid JSON in %s: %s", config_path, exc)
            return False
        except Exception as exc:
            logger.error("Rule reload failed: %s", exc)
            return False

    def _update_circuit_breaker(self, load: float) -> None:
        if load > self._circuit_break_threshold:
            if self._high_load_start is None:
                self._high_load_start = time.time()
            elif time.time() - self._high_load_start > self._circuit_break_duration:
                if not self.stats.is_circuit_open:
                    logger.warning("Circuit breaker OPEN: load %.1f%%", load * 100)
                self.stats.is_circuit_open = True
        else:
            self._high_load_start = None
            if load < self._circuit_recover_threshold and self.stats.is_circuit_open:
                logger.info("Circuit breaker CLOSED")
                self.stats.is_circuit_open = False

    async def _run_filters(self, task: Task, load: float = 0.0) -> str | None:
        payload = task.payload

        if self.stats.is_circuit_open:
            await self.stats.increment("circuit_blocked")
            return "Circuit Breaker Open"

        if payload in self.bloom:
            await self.stats.increment("bloom_blocked")
            return "L1: Bloom Filter"

        if regex_gate(payload, self.rules):
            await self.stats.increment("regex_blocked")
            return "L2: Regex Rule"

        if entropy_gate(payload, self.entropy_low, self.entropy_high, load):
            await self.stats.increment("entropy_blocked")
            return "L3: Entropy"

        if repetition_gate(payload):
            await self.stats.increment("repetition_blocked")
            return "L5: Repetition"

        return None

    async def process_stream(
        self,
        task: Task,
        client_msg_queue: asyncio.Queue | None = None,
    ) -> AsyncGenerator[str, None]:
        """Filter a task and stream from the configured backend if it passes."""
        del client_msg_queue
        await self.stats.increment("active_streams")
        await self.stats.increment("total_requests")
        load = self.stats.active_streams / 100.0
        self.stats.current_load = load
        self._update_circuit_breaker(load)

        try:
            if not await self.bucket_manager.consume(task.client_id, 1.0):
                await self.stats.increment("qos_blocked")
                await self._record(task, Decision.BLOCKED, "L0: QoS Rate Limited")
                yield json.dumps({"error": "Blocked by QoS: Rate Limit Exceeded"})
                return

            block_reason = await self._run_filters(task, load)
            if block_reason is not None:
                await self._record(task, Decision.BLOCKED, block_reason)
                yield json.dumps({"error": f"Blocked by {block_reason}"})
                return

            await self.stats.increment("passed_to_engine")
            await self._record(task, Decision.PASSED, "Passed to Backend")

            backend = self.backend or get_backend(self.backend_type, self.backend_url)
            async for chunk in backend.stream(task.payload, "default"):
                yield chunk
            yield "\n<DONE>"
        finally:
            await self.stats.decrement("active_streams")
            self.stats.current_load = self.stats.active_streams / 100.0

    async def funnel_worker(self, worker_id: int = 0) -> None:
        logger.debug("Funnel worker %d started", worker_id)
        while self.is_running:
            try:
                task = await asyncio.wait_for(self.input_queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                continue

            load = self.output_queue.qsize() / 1000
            self.stats.current_load = load
            self.stats.entropy_low = self.entropy_low
            self.stats.entropy_high = self.entropy_high
            self._update_circuit_breaker(load)

            block_reason = await self._run_filters(task, load)
            if block_reason is not None:
                await self._record(task, Decision.BLOCKED, block_reason)
            else:
                await self.stats.increment("passed_to_engine")
                await self._record(task, Decision.PASSED, "Passed Filter")
                await self.output_queue.put(task)

            self.input_queue.task_done()

        logger.debug("Funnel worker %d stopped", worker_id)

    def create_funnel_tasks(self) -> list[asyncio.Task[None]]:
        return [
            asyncio.create_task(self.funnel_worker(i), name=f"funnel-worker-{i}")
            for i in range(self.worker_count)
        ]

    async def config_watcher(self, config_path: str) -> None:
        while self.is_running:
            await self.reload_rules(config_path)
            await asyncio.sleep(2)

    async def log_worker(self, log_path: str) -> None:
        f = await asyncio.to_thread(open, log_path, "a", buffering=8192)
        try:
            while self.is_running:
                try:
                    entry = await asyncio.wait_for(self.log_queue.get(), timeout=1.0)
                except asyncio.TimeoutError:
                    await asyncio.to_thread(f.flush)
                    continue
                line = json.dumps(entry, ensure_ascii=False) + "\n"
                try:
                    await asyncio.to_thread(f.write, line)
                    if self.log_queue.empty():
                        await asyncio.to_thread(f.flush)
                except OSError as exc:
                    logger.error("Log write failed: %s", exc)
                self.log_queue.task_done()
        finally:
            await asyncio.to_thread(f.close)

    async def _record(self, task: Task, decision: Decision, reason: str = "") -> None:
        entry = {
            "ts": time.time(),
            "task_id": task.id,
            "client_id": task.client_id,
            "payload_hash": hashlib.sha256(task.payload.encode()).hexdigest()[:16],
            "payload_len": len(task.payload),
            "decision": decision.value,
            "reason": reason,
            "load": round(self.stats.current_load, 4),
        }
        try:
            self.log_queue.put_nowait(entry)
        except asyncio.QueueFull:
            pass
