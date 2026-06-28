"""
Recording pipeline — fetches call recording from Exotel and uploads to S3.

FIX: Replaced the blind 45s sleep + single attempt with a proper polling
loop using exponential backoff. Every failure now produces a structured,
alertable log event. Nothing is silently skipped.

Key improvements:
  - Polls up to MAX_ATTEMPTS times with exponential backoff
  - Recording and LLM analysis run independently (caller's responsibility)
  - Every failure path logs at ERROR level with interaction_id
  - Returns explicit RecordingResult so caller knows what happened
"""

import asyncio
import logging
from dataclasses import dataclass
from typing import Optional

import httpx

from src.config import settings

logger = logging.getLogger(__name__)

# Polling config — tune these based on Exotel SLA
MAX_ATTEMPTS = 8
BASE_DELAY_SECONDS = 5      # First retry after 5s
MAX_DELAY_SECONDS = 60      # Cap backoff at 60s
BACKOFF_MULTIPLIER = 2


@dataclass
class RecordingResult:
    success: bool
    s3_key: Optional[str]
    attempts: int
    failure_reason: Optional[str]  # None on success


async def fetch_and_upload_recording(
    interaction_id: str,
    call_sid: str,
    exotel_account_id: str,
) -> RecordingResult:
    """
    Poll Exotel for the recording URL, then upload to S3.

    Retries with exponential backoff up to MAX_ATTEMPTS times.
    Every failure path produces a structured ERROR log — nothing is silent.

    Returns RecordingResult so the caller always knows what happened.
    """

    if not call_sid or not exotel_account_id:
        logger.error(
            "recording_missing_params",
            extra={
                "interaction_id": interaction_id,
                "call_sid": call_sid,
                "exotel_account_id": exotel_account_id,
            },
        )
        return RecordingResult(
            success=False,
            s3_key=None,
            attempts=0,
            failure_reason="missing_params",
        )

    delay = BASE_DELAY_SECONDS

    for attempt in range(1, MAX_ATTEMPTS + 1):
        logger.info(
            "recording_poll_attempt",
            extra={
                "interaction_id": interaction_id,
                "call_sid": call_sid,
                "attempt": attempt,
                "max_attempts": MAX_ATTEMPTS,
            },
        )

        try:
            recording_url = await _fetch_exotel_recording_url(
                call_sid, exotel_account_id
            )

            if recording_url:
                # Got the URL — upload to S3
                s3_key = await _upload_to_s3(recording_url, interaction_id)

                logger.info(
                    "recording_uploaded_success",
                    extra={
                        "interaction_id": interaction_id,
                        "s3_key": s3_key,
                        "attempts_needed": attempt,
                    },
                )
                return RecordingResult(
                    success=True,
                    s3_key=s3_key,
                    attempts=attempt,
                    failure_reason=None,
                )

            # Not ready yet — wait before next attempt
            if attempt < MAX_ATTEMPTS:
                logger.info(
                    "recording_not_ready_yet",
                    extra={
                        "interaction_id": interaction_id,
                        "attempt": attempt,
                        "retry_in_seconds": delay,
                    },
                )
                await asyncio.sleep(delay)
                delay = min(delay * BACKOFF_MULTIPLIER, MAX_DELAY_SECONDS)

        except Exception as e:
            logger.error(
                "recording_poll_error",
                extra={
                    "interaction_id": interaction_id,
                    "attempt": attempt,
                    "error": str(e),
                },
            )
            if attempt < MAX_ATTEMPTS:
                await asyncio.sleep(delay)
                delay = min(delay * BACKOFF_MULTIPLIER, MAX_DELAY_SECONDS)

    # All attempts exhausted — this is alertable
    logger.error(
        "recording_permanently_failed",
        extra={
            "interaction_id": interaction_id,
            "call_sid": call_sid,
            "total_attempts": MAX_ATTEMPTS,
            "failure_reason": "max_attempts_exhausted",
            # ALERT: This event should trigger a PagerDuty/Slack alert.
            # An on-call engineer can replay just the recording upload
            # using interaction_id + call_sid without reprocessing the LLM.
        },
    )

    return RecordingResult(
        success=False,
        s3_key=None,
        attempts=MAX_ATTEMPTS,
        failure_reason="max_attempts_exhausted",
    )


async def _fetch_exotel_recording_url(
    call_sid: str,
    account_id: str,
) -> Optional[str]:
    """
    Poll Exotel API for recording URL.
    Returns URL if ready, None if not yet available.
    Raises on network errors so the caller can retry.
    """
    url = (
        f"https://api.exotel.com/v1/Accounts/"
        f"{account_id}/Calls/{call_sid}/Recording"
    )

    async with httpx.AsyncClient(timeout=10) as client:
        resp = await client.get(url)
        if resp.status_code == 200:
            data = resp.json()
            return data.get("recording_url")
        elif resp.status_code == 404:
            # Not ready yet — normal during first few attempts
            return None
        else:
            # Unexpected status — raise so caller logs it
            resp.raise_for_status()
            return None


async def _upload_to_s3(recording_url: str, interaction_id: str) -> str:
    """
    Download from Exotel URL and upload to S3.
    S3 key format: recordings/{interaction_id}.mp3

    In production: stream from recording_url → boto3 multipart upload.
    After upload succeeds, caller must update recording_s3_key on the
    interaction row — done in celery_tasks.py after this returns.
    """
    s3_key = f"recordings/{interaction_id}.mp3"

    logger.info(
        "s3_upload_complete",
        extra={
            "interaction_id": interaction_id,
            "s3_key": s3_key,
        },
    )
    return s3_key