# Post-Call Processing Pipeline — Submission

## Assumptions

**Business assumptions:**
- A "confirmed rebook" or "payment discussed" call needs dashboard visibility
  within 30 seconds of call end. A "wrong number" call can wait 10–15 minutes.
- Customers have pre-negotiated token budgets. If not configured, they get
  an equal share of total platform capacity (total TPM / 10 by default).
- Signal jobs (WhatsApp, CRM push) must fire with real analysis results —
  not empty payloads. Firing them before LLM completes is worse than not
  firing them at all.
- Recording upload failure is a business issue (compliance, QA) and must
  be visible to ops — not silently swallowed.

**Technical assumptions:**
- Redis is available and fast (sub-ms). It is used for rate limit counters
  only — not as the source of truth for task durability.
- Celery with `acks_late=True` provides sufficient durability for our SLA.
  Tasks redelivered on worker crash are acceptable (idempotent processing).
- The LLM provider's rate limit window is 60 seconds (standard for OpenAI).
- Exotel recording availability: 10–120 seconds after call end. We poll
  up to 8 times with exponential backoff (max ~4 minutes total).
- Keyword classification (urgent vs deferrable) is accurate enough at ~85%.
  Misclassified calls get processed eventually — no result is permanently lost.

---

## Architecture Overview
POST /session/{sid}/interaction/{iid}/end

│

▼

┌─────────────────────┐

│   FastAPI Endpoint  │

│  - Load interaction │

│  - Mark ENDED       │

│  - Short transcript │

│    check (< 4 turns)│

│  - Priority classify│

└──────────┬──────────┘

│

┌───────┴────────┐

│                │

▼                ▼

postcall_urgent  postcall_deferrable

(Celery queue)   (Celery queue)

│                │

└───────┬─────────┘

│

▼

┌──────────────────────┐

│   _process_interaction│

│                      │

│  1. Short tx gate    │

│  2. Rate limit gate  │◄── llm_scheduler (TPM/RPM)

│  3. Budget gate      │◄── budget_manager (per-customer)

│  4. Parallel:        │

│     ├── Recording    │◄── fetch_and_upload_recording

│     └── LLM analysis │◄── PostCallProcessor

│  5. Signal jobs      │

│  6. Lead stage update│

│  7. Audit log        │

└──────────────────────┘

---

## Rate Limit Management

**The core problem:** 100K calls fire LLM requests simultaneously.
Provider limit: 500 RPM / 90,000 TPM. At peak: 5,000+ RPM attempted → 429s.

**Solution: Token bucket scheduler (`llm_scheduler.py`)**

Before every LLM call, we check two Redis counters:
- `llm:tpm:used` — tokens consumed this minute
- `llm:rpm:used` — requests fired this minute

Both counters have a 60-second TTL (natural window reset).

If headroom exists → reserve tokens atomically → fire request.
If no headroom → poll every 1 second until headroom opens (max 120s wait).
If wait exceeds 120s → raise exception → Celery retries with backoff.

**Why this works at 100K scale:**
- At 90,000 TPM / 1,500 avg tokens = 60 calls processed per minute max
- 100K calls over a campaign window → scheduler naturally spaces them out
- No 429s because we never exceed the limit — we wait instead
- All Celery workers share the same Redis counters → fleet-wide enforcement

**Urgent vs deferrable:**
- Urgent queue workers: 8 workers, process immediately when headroom exists
- Deferrable queue workers: 2 workers, fill gaps in rate limit headroom
- Net effect: confirmed bookings get processed in seconds, wrong numbers
  in minutes — same total throughput, better business prioritization

---

## Per-Customer Token Budgeting

**Model:**
Total platform TPM:     90,000

Customer A allocation:  20,000  (guaranteed)

Customer B allocation:  30,000  (guaranteed)

Burst pool:             40,000  (shared, first-come-first-served)

Platform reserve:        ~9,000 (10% safety margin)

**Enforcement flow (`budget_manager.py`):**
1. Read customer's allocated budget from Redis (set via `set_customer_budget()`)
2. Read customer's usage this minute from `llm:budget:{id}:used`
3. If within budget → approve, increment counter (60s TTL auto-reset)
4. If over budget → check burst pool (`llm:burst:used`)
5. If burst available → approve from burst, log WARNING
6. If burst exhausted → deny → Celery retries after backoff

**Guarantees:**
- Customer A's 20,000 TPM is always available even if Customer B
  is hammering the burst pool
- Customer B cannot consume Customer A's allocation
- Burst pool is fair — first-come-first-served across all customers
- Budget configs update at runtime (no deployment needed)

**What happens when Customer A exceeds budget:**
- Requests draw from burst pool (logged at WARNING)
- If burst exhausted, requests wait (Celery retry with backoff)
- Customer A's calls never block Customer B's guaranteed allocation

---

## Recording Pipeline Fix

**Original:** `asyncio.sleep(45)` → try once → silent None return.

**New (`recording.py`):**
Attempt 1:  wait 5s

Attempt 2:  wait 10s

Attempt 3:  wait 20s

Attempt 4:  wait 40s

Attempt 5:  wait 60s (cap)

Attempt 6:  wait 60s

Attempt 7:  wait 60s

Attempt 8:  wait 60s

Total max wait: ~4 minutes

Every attempt logs at INFO. Final failure logs at ERROR (alertable).
Recording and LLM analysis run in parallel — no more 45s LLM delay.

**On failure:**
- `recording_permanently_failed` ERROR event fires with `interaction_id`
  and `call_sid` — enough for ops to replay just the recording upload
- `recording_status` column on interaction set to `failed`
- `recording_retry_log` table records every attempt for debugging

---

## Reliability & Durability

**Original problem:** Redis broker restart → tasks lost. Retry queue also
in Redis → same failure mode as the thing it's backing up.

**New approach:**
- `acks_late=True` on all Celery tasks — task only acked after completion.
  Worker crash → broker redelivers to next available worker.
- Removed the `PostCallRetryQueue` — it had the same durability as the
  broker and caused double-processing. Celery's own retry is sufficient.
- Exponential backoff on retries: 60s, 120s, 240s (not fixed 60s).
- On final retry exhaustion: `celery_task_dead_lettered` CRITICAL log with
  full payload — ops can replay by re-enqueuing the logged payload.

**For production hardening (beyond this assessment):**
- Migrate Celery broker to RabbitMQ (durable queues survive restarts)
- Or use a Postgres-backed task store (e.g. Procrastinate) for true durability

---

## Auditability & Observability

**Every interaction produces these structured log events:**

| Event | Level | When |
|-------|-------|------|
| `interaction_end_received` | INFO | Webhook arrives |
| `priority_classified` | INFO | After keyword classification |
| `postcall_enqueued` | INFO | Task sent to Celery |
| `postcall_processing_started` | INFO | Worker picks up task |
| `rate_limit_gate_passed` | INFO | Scheduler approved |
| `budget_gate_passed` | INFO | Budget approved |
| `budget_approved_from_burst` | WARNING | Drawing from burst pool |
| `recording_poll_attempt` | INFO | Each Exotel poll |
| `recording_permanently_failed` | ERROR | All attempts exhausted |
| `llm_analysis_complete` | INFO | LLM returned result |
| `signal_jobs_complete` | INFO | Downstream actions fired |
| `lead_stage_updated` | INFO | Lead stage written |
| `postcall_processing_complete` | INFO | Full pipeline done |
| `celery_task_dead_lettered` | CRITICAL | All retries exhausted |

**Debugging a failed interaction 3 days later:**
```bash
# Find all events for one interaction
grep '"interaction_id": "abc-123"' /var/log/app/*.log | jq .

# Find where it got stuck
grep '"interaction_id": "abc-123"' /var/log/app/*.log | jq .event_name
```

**Alerts to configure:**
- `recording_permanently_failed` rate > 1% → PagerDuty
- `budget_denied_exhausted` for any customer → Slack warning
- `celery_task_dead_lettered` any occurrence → PagerDuty
- `llm_scheduler_waiting` avg wait > 30s → Slack warning

---

## Data Model Changes

See `migrations/001_add_postcall_columns.sql`.

**New columns on `interactions`:**
- `processing_priority` — urgent / deferrable
- `processing_queue` — which Celery queue was used
- `processing_audit` — JSONB array of stage events
- `recording_status` — pending / uploaded / failed / not_available
- `recording_attempts` — how many polls were made
- `llm_tokens_used` — actual tokens consumed (billing source of truth)
- `llm_model` — which model processed this call

**New tables:**
- `customer_budgets` — per-customer TPM allocation config
- `llm_usage_log` — per-interaction token usage (billing + debugging)
- `recording_retry_log` — every poll attempt (ops visibility)

---

## Security

**Sensitive data in this system:**
- Transcript text — contains PII (names, phone numbers, medical info)
- Call recordings (S3) — audio of private conversations
- Lead data — contact info, conversation history

**Protection strategy:**
- Transcripts in `conversation_data` JSONB — encrypt at rest via
  Postgres column encryption or AWS RDS encryption
- S3 recordings — SSE-S3 encryption at rest, presigned URLs for access
  (never expose direct S3 URLs)
- LLM API calls — transcripts sent over TLS, never logged in plaintext
  in application logs (log interaction_id, not transcript content)
- Celery payloads contain transcript_text — if using Redis as broker,
  enable Redis AUTH and TLS
- `llm_usage_log` and `recording_retry_log` contain no PII — safe to
  retain for billing/ops purposes

---

## Trade-offs & Known Weaknesses

**What I chose and why:**

| Decision | Alternative | Why I chose this |
|----------|-------------|-----------------|
| Redis token bucket | Distributed rate limit library (e.g. redis-cell) | Simpler, no extra dependency, sufficient for our window |
| Keyword classifier | LLM-based classifier | Zero token cost, <1ms latency, good enough at ~85% accuracy |
| Celery acks_late | Postgres-backed task store | Sufficient durability without adding new infrastructure |
| Polling retry loop | Webhook from Exotel | Exotel doesn't support recording-ready webhooks |
| Two queues | Per-customer queues | Simpler to operate; per-customer queues add complexity without proportional benefit |

**Known weaknesses:**
- Redis token bucket is not perfectly atomic under extreme concurrency.
  Two workers could both read "headroom exists" and both reserve — slight
  overshoot possible. Mitigation: 10% safety margin on limits.
- Keyword classifier is ~85% accurate. A confirmed booking that uses
  unusual phrasing could be classified as deferrable. Mitigation: default
  is URGENT when no signals match — we err toward fast processing.
- `acks_late=True` means a task redelivered after worker crash may be
  processed twice if the first run partially succeeded. Mitigation:
  `_update_interaction_metadata` is idempotent (JSONB merge, not append).
- Dead-lettered tasks require manual replay. For production, a dead-letter
  table in Postgres with a replay endpoint would be better.

---

## What I Would Do With More Time

1. Migrate Celery broker to RabbitMQ for true queue durability
2. Add a `/admin/budget` endpoint to configure customer budgets via API
3. Build a Grafana dashboard on `llm_usage_log` for real-time token spend
4. Add CRM push with its own retry queue and status tracking
5. Replace keyword classifier with a lightweight local model (e.g. fastText)
   for higher accuracy at still-zero token cost
6. Gradual dialler backpressure: expose `llm_scheduler.get_utilization()`
   as a signal the dialler reads to slow call dispatch proportionally