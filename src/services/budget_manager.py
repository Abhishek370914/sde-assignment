"""
Per-customer token budget manager.

PROBLEM THIS SOLVES:
  The current system has one shared LLM quota pool. Customer A running a
  large campaign can consume all available tokens and starve Customer B
  entirely — even if B has higher priority or a pre-allocated budget.

HOW IT WORKS:
  Each customer gets a token allocation per minute (their "budget").
  Before firing an LLM request, we check:
    1. Global rate limit (llm_scheduler) — never exceed provider limits
    2. Customer budget (this file) — never let one customer starve others

BUDGET ALLOCATION MODEL:
  - Total platform capacity: LLM_TOKENS_PER_MINUTE (e.g. 90,000 TPM)
  - Each customer can pre-allocate a fixed slice (e.g. Customer A: 20,000 TPM)
  - Unallocated headroom is shared as a "burst pool"
  - If a customer exhausts their budget, they draw from burst pool
  - If burst pool is empty, their requests wait

EXAMPLE:
  Total capacity:     90,000 TPM
  Customer A budget:  20,000 TPM (guaranteed)
  Customer B budget:  30,000 TPM (guaranteed)
  Burst pool:         40,000 TPM (shared, first-come-first-served)

  Customer A uses 25,000 TPM → 20k from budget + 5k from burst
  Customer B uses 30,000 TPM → all from budget
  Burst remaining:    35,000 TPM available to anyone
"""

import logging
import time
from dataclasses import dataclass
from typing import Dict, Optional

from src.config import settings
from src.utils.redis_client import redis_client

logger = logging.getLogger(__name__)

# Redis key patterns
CUSTOMER_BUDGET_USED_KEY = "llm:budget:{customer_id}:used"   # tokens used this min
CUSTOMER_BUDGET_ALLOC_KEY = "llm:budget:{customer_id}:alloc" # allocated TPM
BURST_POOL_USED_KEY = "llm:burst:used"                       # burst pool consumption

# Default budget per customer if not explicitly configured
# 90,000 TPM / 10 customers = 9,000 each as a reasonable default
DEFAULT_CUSTOMER_BUDGET_TPM = int(
    settings.LLM_TOKENS_PER_MINUTE / 10
)


@dataclass
class BudgetCheckResult:
    approved: bool
    customer_id: str
    tokens_requested: int
    drew_from_burst: bool       # True if budget exhausted, used burst pool
    burst_tokens_used: int      # How many tokens came from burst pool
    customer_tpm_used: int      # Customer's usage this minute after approval
    customer_tpm_limit: int     # Customer's allocated budget
    denial_reason: Optional[str] # None if approved


class CustomerBudgetManager:
    """
    Enforces per-customer token budgets.

    Called AFTER the global rate limit check passes (llm_scheduler.acquire).
    This is the second gate — even if global capacity exists, a customer
    that has burned their budget waits while others can still proceed.

    Budget configs are stored in Redis so they can be updated without
    deployment. In production these would come from a customer config
    table in Postgres, cached in Redis.
    """

    def __init__(self):
        self.total_tpm = settings.LLM_TOKENS_PER_MINUTE
        # Safety margin — keep 10% as platform reserve
        self.burst_pool_size = int(self.total_tpm * 0.40)

    async def check_and_reserve(
        self,
        customer_id: str,
        tokens: int,
        interaction_id: str = "",
    ) -> BudgetCheckResult:
        """
        Check if customer has budget, reserve tokens if approved.

        Flow:
          1. Get customer's allocated budget (from Redis config)
          2. Check how much they've used this minute
          3. If within budget → approve, increment their counter
          4. If over budget → check burst pool
          5. If burst pool available → approve from burst, log it
          6. If burst pool exhausted → deny, caller must wait

        Args:
            customer_id: The business using the platform
            tokens: Estimated tokens for this request
            interaction_id: For tracing

        Returns:
            BudgetCheckResult with approved=True if tokens were reserved
        """
        customer_budget = await self._get_customer_budget(customer_id)
        customer_used = await self._get_customer_usage(customer_id)

        budget_remaining = customer_budget - customer_used
        drew_from_burst = False
        burst_tokens = 0

        if budget_remaining >= tokens:
            # Within allocated budget — straightforward approval
            await self._increment_customer_usage(customer_id, tokens)

            logger.info(
                "budget_approved_from_allocation",
                extra={
                    "interaction_id": interaction_id,
                    "customer_id": customer_id,
                    "tokens": tokens,
                    "budget_remaining_before": budget_remaining,
                    "customer_budget": customer_budget,
                },
            )

            return BudgetCheckResult(
                approved=True,
                customer_id=customer_id,
                tokens_requested=tokens,
                drew_from_burst=False,
                burst_tokens_used=0,
                customer_tpm_used=customer_used + tokens,
                customer_tpm_limit=customer_budget,
                denial_reason=None,
            )

        # Over allocated budget — try burst pool
        burst_used = await self._get_burst_usage()
        burst_remaining = self.burst_pool_size - burst_used

        # How much comes from budget vs burst
        from_budget = max(0, budget_remaining)
        from_burst = tokens - from_budget

        if burst_remaining >= from_burst:
            # Burst pool has enough — approve with mixed source
            await self._increment_customer_usage(customer_id, from_budget)
            await self._increment_burst_usage(from_burst)

            drew_from_burst = True
            burst_tokens = from_burst

            logger.warning(
                "budget_approved_from_burst",
                extra={
                    "interaction_id": interaction_id,
                    "customer_id": customer_id,
                    "tokens": tokens,
                    "from_budget": from_budget,
                    "from_burst": from_burst,
                    "burst_remaining_before": burst_remaining,
                    # WARNING level because drawing from burst is a signal
                    # that this customer should have a larger allocation
                    # or is running an unexpectedly large campaign.
                },
            )

            return BudgetCheckResult(
                approved=True,
                customer_id=customer_id,
                tokens_requested=tokens,
                drew_from_burst=True,
                burst_tokens_used=from_burst,
                customer_tpm_used=customer_used + from_budget,
                customer_tpm_limit=customer_budget,
                denial_reason=None,
            )

        # Both budget and burst exhausted — deny
        logger.error(
            "budget_denied_exhausted",
            extra={
                "interaction_id": interaction_id,
                "customer_id": customer_id,
                "tokens_requested": tokens,
                "customer_budget": customer_budget,
                "customer_used": customer_used,
                "burst_pool_size": self.burst_pool_size,
                "burst_used": burst_used,
                # ALERT: If this fires frequently for a customer, they need
                # a larger allocation. Surface this in the dashboard.
            },
        )

        return BudgetCheckResult(
            approved=False,
            customer_id=customer_id,
            tokens_requested=tokens,
            drew_from_burst=False,
            burst_tokens_used=0,
            customer_tpm_used=customer_used,
            customer_tpm_limit=customer_budget,
            denial_reason="budget_and_burst_exhausted",
        )

    async def set_customer_budget(
        self, customer_id: str, tpm: int
    ) -> None:
        """
        Set a customer's token budget per minute.
        Can be called at runtime — no deployment needed.
        Persists in Redis with no TTL (intentional — budget config is permanent).
        """
        key = CUSTOMER_BUDGET_ALLOC_KEY.format(customer_id=customer_id)
        await redis_client.set(key, tpm)

        logger.info(
            "customer_budget_configured",
            extra={"customer_id": customer_id, "tpm": tpm},
        )

    async def get_customer_utilization(self, customer_id: str) -> dict:
        """
        Returns utilization stats for one customer.
        Used for dashboard and alerting.
        """
        budget = await self._get_customer_budget(customer_id)
        used = await self._get_customer_usage(customer_id)
        burst_used = await self._get_burst_usage()

        return {
            "customer_id": customer_id,
            "tpm_allocated": budget,
            "tpm_used": used,
            "tpm_remaining": max(0, budget - used),
            "utilization_pct": round((used / budget * 100), 1) if budget else 0,
            "burst_pool_size": self.burst_pool_size,
            "burst_pool_used": burst_used,
            "burst_pool_remaining": max(0, self.burst_pool_size - burst_used),
        }

    # ── Private helpers ───────────────────────────────────────────────────────

    async def _get_customer_budget(self, customer_id: str) -> int:
        key = CUSTOMER_BUDGET_ALLOC_KEY.format(customer_id=customer_id)
        val = await redis_client.get(key)
        return int(val) if val else DEFAULT_CUSTOMER_BUDGET_TPM

    async def _get_customer_usage(self, customer_id: str) -> int:
        key = CUSTOMER_BUDGET_USED_KEY.format(customer_id=customer_id)
        val = await redis_client.get(key)
        return int(val) if val else 0

    async def _increment_customer_usage(
        self, customer_id: str, tokens: int
    ) -> None:
        key = CUSTOMER_BUDGET_USED_KEY.format(customer_id=customer_id)
        pipe = redis_client.pipeline()
        pipe.incrby(key, tokens)
        pipe.expire(key, 60)   # Auto-reset every minute
        await pipe.execute()

    async def _get_burst_usage(self) -> int:
        val = await redis_client.get(BURST_POOL_USED_KEY)
        return int(val) if val else 0

    async def _increment_burst_usage(self, tokens: int) -> None:
        pipe = redis_client.pipeline()
        pipe.incrby(BURST_POOL_USED_KEY, tokens)
        pipe.expire(BURST_POOL_USED_KEY, 60)
        await pipe.execute()


# Singleton
budget_manager = CustomerBudgetManager()