"""
LLM Rate Limit Scheduler — Token bucket implementation.

THE CORE FIX: Before every LLM call, we check two things:
  1. Is there global TPM (tokens/min) headroom?
  2. Is there global RPM (requests/min) headroom?

If YES → fire immediately
If NO  → wait until the next refill window

This replaces the current behaviour where LLM requests fire unconditionally
and the provider returns 429s that Celery retries blindly.

How token buckets work:
  - Bucket holds up to MAX tokens
  - Refills at a fixed rate every minute
  - Each request consumes tokens before firing
  - If not enough tokens → wait for refill

We use Redis for the counters so all Celery workers share the same state.
"""

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Optional

from src.config import settings
from src.utils.redis_client import redis_client

logger = logging.getLogger(__name__)

# Redis keys
TPM_COUNTER_KEY = "llm:tpm:used"        # tokens used this minute
RPM_COUNTER_KEY = "llm:rpm:used"        # requests fired this minute
WINDOW_START_KEY = "llm:window:start"   # when current 1-min window started


@dataclass
class SchedulerResult:
    approved: bool
    wait_seconds: float       # How long we waited before approval
    tokens_reserved: int      # Tokens reserved for this request
    queue_position: int       # 0 = immediate, >0 = had to wait


class LLMRateLimitScheduler:
    """
    Global rate limit enforcer for LLM API calls.

    All Celery workers share Redis counters so the limits are enforced
    across the entire fleet, not just per-worker.

    Usage:
        scheduler = LLMRateLimitScheduler()
        result = await scheduler.acquire(estimated_tokens=1500)
        # Now safe to fire the LLM request
        response = await call_llm(prompt)
        await scheduler.release(actual_tokens=response.usage.total_tokens)
    """

    def __init__(self):
        self.max_tpm = settings.LLM_TOKENS_PER_MINUTE      # e.g. 90,000
        self.max_rpm = settings.LLM_REQUESTS_PER_MINUTE    # e.g. 500
        self.avg_tokens = settings.LLM_AVG_TOKENS_PER_CALL # e.g. 1500

        # Safety margin — don't use 100% of limit, leave buffer for retries
        self.tpm_limit = int(self.max_tpm * 0.90)
        self.rpm_limit = int(self.max_rpm * 0.90)

    async def acquire(
        self,
        estimated_tokens: int,
        interaction_id: str = "",
        max_wait_seconds: float = 120,
    ) -> SchedulerResult:
        """
        Reserve capacity for one LLM request.

        Blocks until capacity is available or max_wait_seconds is exceeded.
        Uses a polling loop with short sleeps — not a perfect token bucket
        but sufficient for our use case without distributed locking complexity.

        Args:
            estimated_tokens: How many tokens we expect to use (from prompt size)
            interaction_id: For logging/tracing
            max_wait_seconds: Give up after this long (task will retry later)

        Returns:
            SchedulerResult with approved=True if capacity was reserved
        """
        start_time = time.monotonic()
        poll_interval = 1.0   # Check every 1 second
        queue_position = 0

        while True:
            elapsed = time.monotonic() - start_time

            if elapsed > max_wait_seconds:
                logger.error(
                    "llm_scheduler_timeout",
                    extra={
                        "interaction_id": interaction_id,
                        "waited_seconds": round(elapsed, 1),
                        "estimated_tokens": estimated_tokens,
                    },
                )
                return SchedulerResult(
                    approved=False,
                    wait_seconds=elapsed,
                    tokens_reserved=0,
                    queue_position=queue_position,
                )

            # Check current window usage
            tpm_used, rpm_used = await self._get_current_usage()

            tpm_ok = (tpm_used + estimated_tokens) <= self.tpm_limit
            rpm_ok = (rpm_used + 1) <= self.rpm_limit

            if tpm_ok and rpm_ok:
                # Reserve capacity atomically
                await self._reserve(estimated_tokens)

                wait_time = time.monotonic() - start_time
                logger.info(
                    "llm_scheduler_approved",
                    extra={
                        "interaction_id": interaction_id,
                        "waited_seconds": round(wait_time, 2),
                        "tpm_used": tpm_used + estimated_tokens,
                        "tpm_limit": self.tpm_limit,
                        "rpm_used": rpm_used + 1,
                        "rpm_limit": self.rpm_limit,
                        "queue_position": queue_position,
                    },
                )
                return SchedulerResult(
                    approved=True,
                    wait_seconds=wait_time,
                    tokens_reserved=estimated_tokens,
                    queue_position=queue_position,
                )

            # Not enough headroom — log and wait
            if queue_position == 0:
                logger.info(
                    "llm_scheduler_waiting",
                    extra={
                        "interaction_id": interaction_id,
                        "tpm_used": tpm_used,
                        "tpm_limit": self.tpm_limit,
                        "rpm_used": rpm_used,
                        "rpm_limit": self.rpm_limit,
                        "estimated_tokens": estimated_tokens,
                        "tpm_ok": tpm_ok,
                        "rpm_ok": rpm_ok,
                    },
                )

            queue_position += 1
            await asyncio.sleep(poll_interval)

    async def release(self, actual_tokens: int, estimated_tokens: int) -> None:
        """
        Correct the token count after the actual LLM response comes back.

        We reserved estimated_tokens upfront. If actual < estimated, we
        free up the difference so other requests can use it.

        If actual > estimated, we're already over — just log it.
        """
        delta = estimated_tokens - actual_tokens

        if delta > 0:
            # We overestimated — free up the difference
            await redis_client.decrby(TPM_COUNTER_KEY, delta)
            logger.debug(
                "llm_scheduler_token_correction",
                extra={
                    "estimated": estimated_tokens,
                    "actual": actual_tokens,
                    "freed": delta,
                },
            )
        elif delta < 0:
            # We underestimated — log it so we can tune avg_tokens
            logger.warning(
                "llm_scheduler_underestimate",
                extra={
                    "estimated": estimated_tokens,
                    "actual": actual_tokens,
                    "overflow": abs(delta),
                },
            )

    async def get_utilization(self) -> dict:
        """
        Returns current utilization stats.
        Used for monitoring and the gradual backpressure signal.
        """
        tpm_used, rpm_used = await self._get_current_usage()
        return {
            "tpm_used": tpm_used,
            "tpm_limit": self.tpm_limit,
            "tpm_utilization_pct": round((tpm_used / self.tpm_limit) * 100, 1),
            "rpm_used": rpm_used,
            "rpm_limit": self.rpm_limit,
            "rpm_utilization_pct": round((rpm_used / self.rpm_limit) * 100, 1),
        }

    async def _get_current_usage(self):
        """Read current TPM and RPM counters from Redis."""
        tpm = int(await redis_client.get(TPM_COUNTER_KEY) or 0)
        rpm = int(await redis_client.get(RPM_COUNTER_KEY) or 0)
        return tpm, rpm

    async def _reserve(self, tokens: int) -> None:
        """
        Atomically increment both counters.
        TTL of 60s means counters auto-reset every minute — natural window.
        """
        pipe = redis_client.pipeline()
        pipe.incrby(TPM_COUNTER_KEY, tokens)
        pipe.expire(TPM_COUNTER_KEY, 60)
        pipe.incr(RPM_COUNTER_KEY)
        pipe.expire(RPM_COUNTER_KEY, 60)
        await pipe.execute()


# Singleton — shared across all imports in this process
llm_scheduler = LLMRateLimitScheduler()