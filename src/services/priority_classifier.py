"""
Priority Classifier — decides whether a call needs immediate LLM analysis
or can be deferred until rate limit headroom opens up.

THE BUSINESS PROBLEM:
  At 100K calls, we can't process everything immediately — the LLM rate
  limit won't allow it. So we need to decide: which calls matter RIGHT NOW
  and which can wait 5-10 minutes?

  The answer comes from the transcript itself. A confirmed rebook needs
  immediate processing so the sales team can act. A "wrong number" call
  has no urgency — it just needs a stage update.

TWO PROCESSING PATHS:
  URGENT   → joins the high-priority queue, processed within seconds
  DEFERRABLE → joins the low-priority queue, processed when headroom exists

HOW WE CLASSIFY WITHOUT SPENDING LLM TOKENS:
  We use cheap keyword matching on the transcript BEFORE deciding whether
  to spend LLM quota. This costs zero tokens and takes <1ms.

  Urgent signals (process now):
    - Rebook / appointment confirmed
    - Payment mentioned
    - Callback requested
    - Escalation / complaint

  Deferrable signals (can wait):
    - Wrong number / not interested
    - Very short transcript (< 4 turns already handled upstream)
    - Do not call / DNC request
    - No meaningful content

  Default: URGENT (when in doubt, process fast)
"""

import logging
from dataclasses import dataclass
from enum import Enum
from typing import List

logger = logging.getLogger(__name__)


class ProcessingPriority(str, Enum):
    URGENT = "urgent"         # Process immediately, high-priority queue
    DEFERRABLE = "deferrable" # Process when headroom exists, low-priority queue


@dataclass
class ClassificationResult:
    priority: ProcessingPriority
    reason: str               # Human-readable reason for the classification
    matched_signals: List[str] # Which keywords triggered this classification
    confidence: str           # "high" | "medium" | "low"


# Keyword sets — tuned based on sample transcripts in tests/fixtures/
URGENT_KEYWORDS = [
    # Appointment / rebook signals
    "confirm", "confirmed", "book", "booked", "schedule", "scheduled",
    "appointment", "rebook", "rescheduled", "slot", "tomorrow", "monday",
    "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
    "next week", "3 pm", "2 pm", "morning", "afternoon", "evening",

    # Payment signals
    "payment", "pay", "paid", "invoice", "amount", "price", "cost",
    "quote", "discount", "offer", "deal",

    # Callback / follow-up signals
    "call back", "callback", "follow up", "follow-up", "call me",
    "ring me", "try again",

    # Escalation signals
    "complaint", "manager", "supervisor", "escalate", "unhappy",
    "frustrated", "urgent", "immediately",

    # Interest signals
    "interested", "tell me more", "send details", "whatsapp",
    "email me", "yes", "sure", "okay let's",
]

DEFERRABLE_KEYWORDS = [
    # Wrong number / irrelevant
    "wrong number", "wrong person", "not me", "different number",
    "who is this", "how did you get",

    # Hard disinterest
    "not interested", "don't call", "do not call", "remove",
    "unsubscribe", "stop calling", "never call", "dnc",
    "no thank you", "not looking", "already have",

    # No meaningful content
    "hello hello", "can't hear", "bad signal", "breaking up",
    "call dropped", "busy", "in a meeting",
]


class PriorityClassifier:
    """
    Classifies call transcripts into URGENT or DEFERRABLE without LLM tokens.

    This runs synchronously (no async needed — pure string matching).
    Called in the endpoint before enqueuing to Celery so we can route
    to the correct queue immediately.
    """

    def classify(self, transcript_text: str) -> ClassificationResult:
        """
        Classify a transcript by keyword matching.

        Args:
            transcript_text: Full transcript as a string

        Returns:
            ClassificationResult with priority and reasoning
        """
        if not transcript_text or not transcript_text.strip():
            return ClassificationResult(
                priority=ProcessingPriority.DEFERRABLE,
                reason="empty_transcript",
                matched_signals=[],
                confidence="high",
            )

        text_lower = transcript_text.lower()

        # Check deferrable signals first — if it's clearly a dead end, defer
        deferrable_matches = [
            kw for kw in DEFERRABLE_KEYWORDS if kw in text_lower
        ]

        urgent_matches = [
            kw for kw in URGENT_KEYWORDS if kw in text_lower
        ]

        # Decision logic
        if deferrable_matches and not urgent_matches:
            # Clear deferrable — wrong number, DNC, no interest
            result = ClassificationResult(
                priority=ProcessingPriority.DEFERRABLE,
                reason="deferrable_signals_only",
                matched_signals=deferrable_matches[:5],  # Top 5 for logging
                confidence="high",
            )

        elif urgent_matches and not deferrable_matches:
            # Clear urgent — booking, payment, interest
            result = ClassificationResult(
                priority=ProcessingPriority.URGENT,
                reason="urgent_signals_present",
                matched_signals=urgent_matches[:5],
                confidence="high",
            )

        elif urgent_matches and deferrable_matches:
            # Mixed signals — customer said "not interested" but also
            # mentioned a callback. Err on the side of urgent.
            result = ClassificationResult(
                priority=ProcessingPriority.URGENT,
                reason="mixed_signals_defaulting_to_urgent",
                matched_signals=urgent_matches[:3] + deferrable_matches[:2],
                confidence="medium",
            )

        else:
            # No signals matched either way — default to urgent
            # Better to process fast and find nothing than to defer
            # a confirmed booking because we missed a keyword.
            result = ClassificationResult(
                priority=ProcessingPriority.URGENT,
                reason="no_signals_defaulting_to_urgent",
                matched_signals=[],
                confidence="low",
            )

        logger.info(
            "priority_classified",
            extra={
                "priority": result.priority.value,
                "reason": result.reason,
                "confidence": result.confidence,
                "urgent_matches": len(urgent_matches),
                "deferrable_matches": len(deferrable_matches),
            },
        )

        return result


# Singleton
priority_classifier = PriorityClassifier()