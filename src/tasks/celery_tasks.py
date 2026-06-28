"""
Celery tasks for post-call processing.

WHAT CHANGED FROM THE ORIGINAL:
  1. LLM requests now go through llm_scheduler (rate limit gate)
  2. LLM requests now go through budget_manager (per-customer budget gate)
  3. Recording runs in parallel with LLM analysis (not sequential)
  4. Two queues: postcall_urgent and postcall_deferrable
  5. Structured audit logging at every step with interaction_id
  6. Recording failures produce alertable ERROR logs (not silent skips)
  7. Single retry mechanism (removed the double-retry chaos)
  8. Exponential backoff on retries (not fixed 60s)
  9. Short transcript gate enforced HERE too (not just in endpoint)

QUEUE ROUTING:
  postcall_urgent     → confirmed bookings, payments, callbacks
  postcall_deferrable → wrong numbers, not interested, DNC

  Workers can be scaled independently:
    celery -A src.tasks.celery_app worker -Q postcall_urgent -c 8
    celery -A src.tasks.celery_app worker -Q postcall_deferrable -c 2
"""

import asyncio
import logging
from datetime import datetime
from typing import Any, Dict

from src.tasks.celery_app import celery_app
from src.services.post_call_processor import PostCallProcessor, PostCallContext
from src.services.recording import fetch_and_upload_recording
from src.services.signal_jobs import trigger_signal_jobs, update_lead_stage
from src.services.llm_scheduler import llm_scheduler
from src.services.budget_manager import budget_manager
from src.config import settings

logger = logging.getLogger(__name__)


def _make_context(payload: Dict[str, Any]) -> PostCallContext:
    """Build PostCallContext from Celery payload."""
    return PostCallContext(
        interaction_id=payload["interaction_id"],
        session_id=payload["session_id"],
        lead_id=payload["lead_id"],
        campaign_id=payload["campaign_id"],
        customer_id=payload["customer_id"],
        agent_id=payload["agent_id"],
        call_sid=payload.get("call_sid", ""),
        transcript_text=payload.get("transcript_text", ""),
        conversation_data=payload.get("conversation_data", {}),
        additional_data=payload.get("additional_data", {}),
        ended_at=datetime.fromisoformat(payload["ended_at"]),
        exotel_account_id=payload.get("exotel_account_id"),
    )


# ── Shared task logic ─────────────────────────────────────────────────────────

def _run_task(self, payload: Dict[str, Any]) -> None:
    """
    Shared entry point for both urgent and deferrable tasks.
    Spins up an event loop (Celery workers are sync by default).
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    interaction_id = payload.get("interaction_id", "unknown")

    try:
        loop.run_until_complete(_process_interaction(payload))

    except Exception as e:
        attempt = self.request.retries + 1
        max_retries = self.max_retries

        logger.error(
            "celery_task_failed",
            extra={
                "interaction_id": interaction_id,
                "error": str(e),
                "error_type": type(e).__name__,
                "attempt": attempt,
                "max_retries": max_retries,
            },
        )

        if attempt <= max_retries:
            # Exponential backoff: 60s, 120s, 240s
            countdown = 60 * (2 ** (attempt - 1))
            logger.info(
                "celery_task_retrying",
                extra={
                    "interaction_id": interaction_id,
                    "retry_in_seconds": countdown,
                    "attempt": attempt,
                },
            )
            raise self.retry(exc=e, countdown=countdown)

        # All retries exhausted — structured dead-letter log
        # An on-call engineer can replay this using interaction_id
        logger.critical(
            "celery_task_dead_lettered",
            extra={
                "interaction_id": interaction_id,
                "final_error": str(e),
                "total_attempts": attempt,
                "payload": payload,
                # ALERT: This should page on-call.
                # Replay: re-enqueue payload to postcall_urgent manually.
            },
        )

    finally:
        loop.close()


# ── Urgent task ───────────────────────────────────────────────────────────────

@celery_app.task(
    name="process_interaction_urgent",
    bind=True,
    max_retries=3,
    acks_late=True,
    queue="postcall_urgent",
)
def process_interaction_urgent(self, payload: Dict[str, Any]):
    """
    High-priority post-call processing.
    For: confirmed bookings, payments, callbacks, escalations.
    Workers on this queue should be scaled up during campaign peaks.
    """
    logger.info(
        "urgent_task_started",
        extra={
            "interaction_id": payload.get("interaction_id"),
            "customer_id": payload.get("customer_id"),
            "campaign_id": payload.get("campaign_id"),
        },
    )
    _run_task(self, payload)


# ── Deferrable task ───────────────────────────────────────────────────────────

@celery_app.task(
    name="process_interaction_deferrable",
    bind=True,
    max_retries=3,
    acks_late=True,
    queue="postcall_deferrable",
)
def process_interaction_deferrable(self, payload: Dict[str, Any]):
    """
    Low-priority post-call processing.
    For: wrong numbers, not interested, DNC requests.
    Processed when rate limit headroom exists — may be delayed 5-15 mins.
    """
    logger.info(
        "deferrable_task_started",
        extra={
            "interaction_id": payload.get("interaction_id"),
            "customer_id": payload.get("customer_id"),
            "campaign_id": payload.get("campaign_id"),
        },
    )
    _run_task(self, payload)


# ── Keep original task name for backward compatibility ────────────────────────

@celery_app.task(
    name="process_interaction_end_background_task",
    bind=True,
    max_retries=3,
    acks_late=True,
    queue="postcall_urgent",
)
def process_interaction_end_background_task(self, payload: Dict[str, Any]):
    """
    Original task name — kept for backward compatibility.
    Routes to urgent queue by default.
    New code should use process_interaction_urgent or process_interaction_deferrable.
    """
    _run_task(self, payload)


# ── Core processing logic ─────────────────────────────────────────────────────

async def _process_interaction(payload: Dict[str, Any]) -> None:
    """
    Full post-call processing pipeline.

    Steps:
      1. Audit log: processing started
      2. Short transcript check (skip LLM if < 4 turns)
      3. Rate limit gate (llm_scheduler)
      4. Budget gate (budget_manager)
      5. Recording fetch + LLM analysis IN PARALLEL
      6. Write results to interaction_metadata
      7. Trigger signal jobs
      8. Update lead stage
      9. Audit log: processing complete
    """
    ctx = _make_context(payload)
    interaction_id = ctx.interaction_id

    # ── Audit: started ────────────────────────────────────────────────────────
    logger.info(
        "postcall_processing_started",
        extra={
            "interaction_id": interaction_id,
            "customer_id": ctx.customer_id,
            "campaign_id": ctx.campaign_id,
            "agent_id": ctx.agent_id,
            "ended_at": ctx.ended_at.isoformat(),
        },
    )

    # ── Step 1: Short transcript gate ─────────────────────────────────────────
    # Enforced here too (not just in endpoint) so requeued tasks
    # after a crash also respect this gate.
    transcript_turns = payload.get("conversation_data", {}).get("transcript", [])
    if len(transcript_turns) < 4:
        logger.info(
            "short_transcript_skipped",
            extra={
                "interaction_id": interaction_id,
                "turn_count": len(transcript_turns),
            },
        )
        # Update stage directly — no LLM needed
        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=interaction_id,
            call_stage="short_call",
        )
        logger.info(
            "postcall_processing_complete",
            extra={
                "interaction_id": interaction_id,
                "path": "short_transcript_fast_path",
                "llm_tokens_used": 0,
            },
        )
        return

    # ── Step 2: Rate limit gate ───────────────────────────────────────────────
    estimated_tokens = settings.LLM_AVG_TOKENS_PER_CALL

    scheduler_result = await llm_scheduler.acquire(
        estimated_tokens=estimated_tokens,
        interaction_id=interaction_id,
    )

    if not scheduler_result.approved:
        raise Exception(
            f"LLM rate limit scheduler timed out after "
            f"{scheduler_result.wait_seconds:.1f}s — will retry"
        )

    logger.info(
        "rate_limit_gate_passed",
        extra={
            "interaction_id": interaction_id,
            "waited_seconds": round(scheduler_result.wait_seconds, 2),
            "tokens_reserved": scheduler_result.tokens_reserved,
        },
    )

    # ── Step 3: Budget gate ───────────────────────────────────────────────────
    budget_result = await budget_manager.check_and_reserve(
        customer_id=ctx.customer_id,
        tokens=estimated_tokens,
        interaction_id=interaction_id,
    )

    if not budget_result.approved:
        # Release the global rate limit reservation we just took
        await llm_scheduler.release(
            actual_tokens=0,
            estimated_tokens=estimated_tokens,
        )
        raise Exception(
            f"Customer {ctx.customer_id} budget exhausted — will retry"
        )

    logger.info(
        "budget_gate_passed",
        extra={
            "interaction_id": interaction_id,
            "customer_id": ctx.customer_id,
            "drew_from_burst": budget_result.drew_from_burst,
            "customer_tpm_used": budget_result.customer_tpm_used,
            "customer_tpm_limit": budget_result.customer_tpm_limit,
        },
    )

    # ── Steps 4+5: Recording + LLM IN PARALLEL ───────────────────────────────
    # These are completely independent — LLM reads transcript, not audio.
    # Running in parallel saves ~45s of wall time per interaction.
    processor = PostCallProcessor()

    recording_task = asyncio.create_task(
        fetch_and_upload_recording(
            interaction_id=interaction_id,
            call_sid=ctx.call_sid,
            exotel_account_id=ctx.exotel_account_id or "",
        )
    )

    llm_task = asyncio.create_task(
        processor.process_post_call(ctx, single_prompt=True)
    )

    # Wait for both — recording failure doesn't block LLM result
    recording_result, llm_result = await asyncio.gather(
        recording_task,
        llm_task,
        return_exceptions=True,
    )

    # ── Handle recording result ───────────────────────────────────────────────
    if isinstance(recording_result, Exception):
        logger.error(
            "recording_task_exception",
            extra={
                "interaction_id": interaction_id,
                "error": str(recording_result),
            },
        )
    elif recording_result.success:
        logger.info(
            "recording_complete",
            extra={
                "interaction_id": interaction_id,
                "s3_key": recording_result.s3_key,
                "attempts": recording_result.attempts,
            },
        )
    else:
        # Structured alertable failure — not a silent skip
        logger.error(
            "recording_failed_alertable",
            extra={
                "interaction_id": interaction_id,
                "failure_reason": recording_result.failure_reason,
                "attempts": recording_result.attempts,
                # ALERT: Page on-call if this rate exceeds threshold
            },
        )

    # ── Handle LLM result ─────────────────────────────────────────────────────
    if isinstance(llm_result, Exception):
        # Correct the token reservation since we didn't actually use them
        await llm_scheduler.release(
            actual_tokens=0,
            estimated_tokens=estimated_tokens,
        )
        raise llm_result  # Triggers Celery retry

    # Correct token count with actual usage
    await llm_scheduler.release(
        actual_tokens=llm_result.tokens_used,
        estimated_tokens=estimated_tokens,
    )

    logger.info(
        "llm_analysis_complete",
        extra={
            "interaction_id": interaction_id,
            "customer_id": ctx.customer_id,
            "campaign_id": ctx.campaign_id,
            "call_stage": llm_result.call_stage,
            "tokens_used": llm_result.tokens_used,
            "latency_ms": round(llm_result.latency_ms, 1),
            "drew_from_burst": budget_result.drew_from_burst,
        },
    )

    # ── Step 6: Signal jobs ───────────────────────────────────────────────────
    # Now fires AFTER LLM result is available — not with empty payload
    try:
        await trigger_signal_jobs(
            interaction_id=interaction_id,
            session_id=ctx.session_id,
            campaign_id=ctx.campaign_id,
            analysis_result=llm_result.raw_response,
        )
        logger.info(
            "signal_jobs_complete",
            extra={"interaction_id": interaction_id},
        )
    except Exception as e:
        # Non-fatal — LLM result is already saved. Log and continue.
        logger.error(
            "signal_jobs_failed",
            extra={
                "interaction_id": interaction_id,
                "error": str(e),
                # TODO: Add signal_jobs to a retry queue separately
            },
        )

    # ── Step 7: Lead stage update ─────────────────────────────────────────────
    try:
        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=interaction_id,
            call_stage=llm_result.call_stage,
        )
        logger.info(
            "lead_stage_updated",
            extra={
                "interaction_id": interaction_id,
                "call_stage": llm_result.call_stage,
            },
        )
    except Exception as e:
        logger.error(
            "lead_stage_update_failed",
            extra={
                "interaction_id": interaction_id,
                "error": str(e),
            },
        )

    # ── Audit: complete ───────────────────────────────────────────────────────
    logger.info(
        "postcall_processing_complete",
        extra={
            "interaction_id": interaction_id,
            "customer_id": ctx.customer_id,
            "campaign_id": ctx.campaign_id,
            "call_stage": llm_result.call_stage,
            "llm_tokens_used": llm_result.tokens_used,
            "llm_latency_ms": round(llm_result.latency_ms, 1),
            "recording_success": (
                not isinstance(recording_result, Exception)
                and recording_result.success
            ),
            "path": "full_processing",
        },
    )