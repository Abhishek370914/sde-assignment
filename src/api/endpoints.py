"""
FastAPI endpoint for ending an interaction.

POST /session/{session_id}/interaction/{interaction_id}/end

WHAT CHANGED FROM ORIGINAL:
  1. Priority classification happens here before enqueuing
     - Urgent calls → postcall_urgent queue
     - Deferrable calls → postcall_deferrable queue
  2. signal_jobs and lead_stage NO LONGER fire here with empty payload
     - They now fire in celery_tasks.py AFTER LLM result is available
  3. Structured audit log at entry point with correlation ID
  4. Short transcript fast path preserved and improved
"""

import logging
from datetime import datetime
from typing import Any, Dict, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.services.priority_classifier import priority_classifier, ProcessingPriority
from src.tasks.celery_tasks import (
    process_interaction_urgent,
    process_interaction_deferrable,
)

logger = logging.getLogger(__name__)
router = APIRouter()


class InteractionEndRequest(BaseModel):
    call_sid: Optional[str] = None
    duration_seconds: Optional[int] = None
    call_status: Optional[str] = None
    additional_data: Optional[Dict[str, Any]] = None


class InteractionEndResponse(BaseModel):
    status: str
    interaction_id: str
    message: str
    priority: str        # "urgent" or "deferrable" — visible to caller
    celery_task_id: str


@router.post(
    "/session/{session_id}/interaction/{interaction_id}/end",
    response_model=InteractionEndResponse,
)
async def end_interaction(
    session_id: UUID,
    interaction_id: UUID,
    request: InteractionEndRequest,
):
    """
    End an interaction and route to the correct processing queue.

    Flow:
      1. Load interaction from DB
      2. Mark status ENDED
      3. Build transcript text
      4. Short transcript check → fast path (no LLM)
      5. Priority classify → urgent or deferrable
      6. Enqueue to correct Celery queue
      7. Return 200 with priority and task ID
    """
    iid = str(interaction_id)
    sid = str(session_id)

    # Audit entry point — every interaction traceable from here
    logger.info(
        "interaction_end_received",
        extra={
            "interaction_id": iid,
            "session_id": sid,
            "call_sid": request.call_sid,
            "duration_seconds": request.duration_seconds,
        },
    )

    try:
        interaction = await _load_interaction(interaction_id)

        if not interaction:
            raise HTTPException(status_code=404, detail="Interaction not found")

        await _update_interaction_status(
            interaction_id=iid,
            status="ENDED",
            ended_at=datetime.utcnow(),
            duration=request.duration_seconds,
            call_sid=request.call_sid,
        )

        transcript = interaction.get("conversation_data", {}).get("transcript", [])
        transcript_text = "\n".join(
            f"{turn.get('role', 'unknown')}: {turn.get('content', '')}"
            for turn in transcript
        )

        # ── Short transcript fast path ────────────────────────────────────────
        # < 4 turns: wrong number, immediate hangup, network drop.
        # No LLM needed. Celery task handles the stage update.
        if len(transcript) < 4:
            logger.info(
                "short_transcript_fast_path",
                extra={
                    "interaction_id": iid,
                    "turn_count": len(transcript),
                },
            )

            celery_payload = _build_payload(
                iid, sid, interaction, request, transcript_text
            )

            # Still goes through Celery for durability —
            # no more fire-and-forget asyncio.create_task
            task = process_interaction_deferrable.apply_async(
                args=[celery_payload],
                queue="postcall_deferrable",
            )

            logger.info(
                "short_transcript_enqueued",
                extra={
                    "interaction_id": iid,
                    "celery_task_id": task.id,
                    "queue": "postcall_deferrable",
                },
            )

            return InteractionEndResponse(
                status="ok",
                interaction_id=iid,
                message="Short transcript queued for fast processing",
                priority="deferrable",
                celery_task_id=task.id,
            )

        # ── Priority classification ───────────────────────────────────────────
        # Keyword match on transcript — zero LLM tokens, <1ms
        classification = priority_classifier.classify(transcript_text)

        logger.info(
            "priority_classified",
            extra={
                "interaction_id": iid,
                "priority": classification.priority.value,
                "reason": classification.reason,
                "confidence": classification.confidence,
                "matched_signals": classification.matched_signals,
            },
        )

        celery_payload = _build_payload(
            iid, sid, interaction, request, transcript_text
        )
        celery_payload["priority"] = classification.priority.value

        # ── Route to correct queue ────────────────────────────────────────────
        if classification.priority == ProcessingPriority.URGENT:
            task = process_interaction_urgent.apply_async(
                args=[celery_payload],
                queue="postcall_urgent",
            )
            queue_name = "postcall_urgent"
        else:
            task = process_interaction_deferrable.apply_async(
                args=[celery_payload],
                queue="postcall_deferrable",
            )
            queue_name = "postcall_deferrable"

        logger.info(
            "postcall_enqueued",
            extra={
                "interaction_id": iid,
                "celery_task_id": task.id,
                "queue": queue_name,
                "priority": classification.priority.value,
            },
        )

        return InteractionEndResponse(
            status="ok",
            interaction_id=iid,
            message=f"Interaction queued for {classification.priority.value} processing",
            priority=classification.priority.value,
            celery_task_id=task.id,
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(
            "end_interaction_failed",
            extra={
                "interaction_id": iid,
                "error": str(e),
            },
        )
        raise HTTPException(status_code=500, detail="Internal server error")


def _build_payload(
    interaction_id: str,
    session_id: str,
    interaction: Dict[str, Any],
    request: InteractionEndRequest,
    transcript_text: str,
) -> Dict[str, Any]:
    """Build the Celery task payload from request + DB data."""
    return {
        "interaction_id": interaction_id,
        "session_id": session_id,
        "lead_id": interaction["lead_id"],
        "campaign_id": interaction["campaign_id"],
        "customer_id": interaction["customer_id"],
        "agent_id": interaction["agent_id"],
        "call_sid": request.call_sid,
        "transcript_text": transcript_text,
        "conversation_data": interaction.get("conversation_data", {}),
        "additional_data": request.additional_data or {},
        "ended_at": datetime.utcnow().isoformat(),
        "exotel_account_id": interaction.get("exotel_account_id"),
    }


async def _load_interaction(interaction_id: UUID) -> Optional[Dict[str, Any]]:
    """Load interaction from DB. Mock for local dev."""
    return {
        "id": str(interaction_id),
        "lead_id": "mock-lead-id",
        "campaign_id": "mock-campaign-id",
        "customer_id": "mock-customer-id",
        "agent_id": "mock-agent-id",
        "exotel_account_id": "mock-exotel-account",
        "conversation_data": {
            "transcript": [
                {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
                {"role": "customer", "content": "Yes, speaking."},
                {"role": "agent", "content": "I'm calling about your recent inquiry."},
                {"role": "customer", "content": "Oh yes, I was looking at the product."},
                {"role": "agent", "content": "Would you like to schedule a demo?"},
                {"role": "customer", "content": "Sure, let's do tomorrow at 3 PM."},
                {"role": "agent", "content": "Perfect, booked for tomorrow at 3 PM."},
                {"role": "customer", "content": "Thank you, bye."},
            ]
        },
    }


async def _update_interaction_status(
    interaction_id: str,
    status: str,
    ended_at: datetime,
    duration: Optional[int],
    call_sid: Optional[str],
) -> None:
    """Update interaction status in DB."""
    logger.info(
        "interaction_status_updated",
        extra={
            "interaction_id": interaction_id,
            "status": status,
            "ended_at": ended_at.isoformat(),
            "duration_seconds": duration,
            "call_sid": call_sid,
        },
    )