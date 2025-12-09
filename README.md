
# Project Scribe – AI Call Analyzer
## Backend Service Architecture & Implementation Plan

---

## 1. Overview & Effort Estimate

**Goal:** Design and implement a new microservice, **scribe-service**, that:
- Consumes events when a call recording is uploaded.
- Orchestrates transcription via an external vendor.
- Runs AI analysis on the transcript using an internal model capped at **8k tokens per request**.
- Persists transcript + analysis.
- Exposes a **REST API** so other NexusFlow services can read status and results.

**Effort estimate (for one backend engineer):**

- Total: **~12–15 working days (~2.5–3 weeks)** for a production-ready MVP.
- Breakdown:
  - Service scaffolding, CI/CD, infra wiring: **2–3 days**
  - Message queue integration & job state machine: **2–3 days**
  - Transcription vendor integration (retries, error handling): **3 days**
  - AI analysis integration + long-transcript handling: **3–4 days**
  - Data model, storage, REST API, auth: **2–3 days**
  - Metrics, logging, docs, handover: **1–2 days**

Key complexity comes from:
- Handling long transcripts under the 8k-token limit.
- Coordinating multiple asynchronous steps (audio upload → transcription → analysis).
- Making the system robust to external API failures.

---

## 2. High‑Level Architecture

### 2.1 Main Components

New microservice: **scribe-service**, deployed as its own container (e.g., Go or Python) and integrating with existing platform infrastructure.

It interacts with:

- **Message Broker** (Kafka / RabbitMQ):
  - Receives “audio uploaded” events.
  - Schedules work for transcription and analysis.
  - Emits “analysis completed/failed” events.
- **Object Storage** (e.g., S3-compatible):
  - Stores audio recordings.
  - Stores large transcript and analysis blobs.
- **Transcription Vendor API**:
  - Third‑party service that converts audio → text.
- **Internal AI Analysis API**:
  - HTTP endpoint, e.g. `POST /api/v1/analyze`, with an **8k-token** limit.
- **Primary Database (PostgreSQL)**:
  - Stores job metadata, job status, and structured analysis in JSONB.
- **Optional Cache (Redis)**:
  - Used for hot status lookups or rate limiting (nice‑to‑have, not essential for v1).

### 2.2 End‑to‑End Flow

1. **Call Recorded & Uploaded**
   - Upstream service uploads the audio file to object storage.
   - It publishes an event on the broker:  
     `call.audio.uploaded` with `{ call_id, audio_uri, user_id, duration, … }`.

2. **Ingestion (scribe-service)**
   - A consumer in `scribe-service` listens to `call.audio.uploaded`.
   - It **upserts** a row in `call_analysis_jobs` for this `call_id`:
     - `status = PENDING`.
   - It sends a message to `scribe.transcription.requests` to schedule transcription.

3. **Transcription Stage**
   - A **transcription worker pool** consumes from `scribe.transcription.requests`.
   - It sets the job status → `TRANSCRIBING`.
   - It calls the **transcription vendor**:
     - Either synchronous: send `audio_uri`, wait for result.
     - Or asynchronous: submit job, then poll or process a vendor webhook.
   - On success:
     - It stores the transcript in object storage (e.g., `s3://…/transcripts/{call_id}.json`).
     - It updates the job with `transcript_uri`, language, duration.
     - It enqueues a message to `scribe.analysis.requests` for the analysis stage.
   - On failure:
     - It retries with exponential backoff.
     - After max retries, it records error details and sets status → `TRANSCRIPTION_FAILED`.
     - It emits a `call.analysis.completed` event with failure status.

4. **AI Analysis Stage**
   - An **analysis worker pool** consumes from `scribe.analysis.requests`.
   - It sets job status → `ANALYZING`.
   - It loads the transcript, uses the **long‑transcript strategy** (Section 5), and calls the AI analysis API multiple times as needed.
   - It combines per‑chunk results into a **single structured analysis**.
   - It persists results and sets status → `COMPLETED`.
   - It emits a `call.analysis.completed` event with success status.

5. **Downstream Consumption**
   - Other services (e.g., Notifications, UI backend) subscribe to `call.analysis.completed`:
     - Trigger emails, webhooks, or in‑app notifications.
   - Clients can also **poll** `GET /api/v1/calls/{call_id}/analysis` to check status and fetch results.

This architecture is **event‑driven**, fault‑tolerant, and horizontally scalable by increasing worker counts.

---

## 3. Job State Machine & Messaging

### 3.1 Job States

We track each call analysis through clearly defined states in Postgres:

- `PENDING` – job created, waiting to start.
- `TRANSCRIBING` – transcription in progress.
- `TRANSCRIPTION_FAILED` – permanent failure at transcription stage.
- `ANALYZING` – AI analysis in progress.
- `ANALYSIS_FAILED` – permanent failure at analysis stage.
- `COMPLETED` – analysis done and stored.

State transitions:

- `PENDING` → `TRANSCRIBING` → `ANALYZING` → `COMPLETED`
- Or:
  - `TRANSCRIBING` → `TRANSCRIPTION_FAILED`
  - `ANALYZING` → `ANALYSIS_FAILED`

All updates are **idempotent**: workers can safely reprocess messages without corrupting the state.

### 3.2 Message Topics / Queues

Assuming Kafka‑style topics:

- **Inbound domain event**
  - `call.audio.uploaded`
- **Internal work queues**
  - `scribe.transcription.requests`
  - `scribe.analysis.requests`
- **Outbound domain event**
  - `call.analysis.completed`

Message examples:

- `call.audio.uploaded`:
  ```json
  {
    "call_id": "abc123",
    "audio_uri": "s3://calls/audio/abc123.mp3",
    "user_id": "u-001",
    "duration_seconds": 3600
  }
  ```

- `call.analysis.completed`:
  ```json
  {
    "call_id": "abc123",
    "status": "COMPLETED",
    "error_code": null
  }
  ```

Retry and dead‑letter queue (DLQ) policy:

- Each worker:
  - Retries transient failures (timeouts, 5xx) with exponential backoff.
  - After **N** attempts, sends the message to a DLQ and marks the job as failed.

---

## 4. Data Storage Design

### 4.1 Job Table

Relational storage in **PostgreSQL**.

**Table: `call_analysis_jobs`**

- `id` (UUID, PK)
- `call_id` (STRING, unique, indexed)
- `user_id` (STRING, nullable)
- `audio_uri` (STRING)
- `status` (ENUM: PENDING, TRANSCRIBING, TRANSCRIPTION_FAILED, ANALYZING, ANALYSIS_FAILED, COMPLETED)
- `transcript_uri` (STRING, nullable)
- `language` (STRING, nullable)
- `duration_seconds` (INT, nullable)
- `analysis_summary` (JSONB, nullable)  
  Example fields:
  - `overall_sentiment`
  - `sentiment_score`
  - `topics`
  - `action_items`
  - `sentiment_over_time`
- `error_code` (STRING, nullable)
- `error_message` (TEXT, nullable)
- Timestamps:
  - `created_at`
  - `updated_at`
  - `transcription_started_at`, `transcription_completed_at`
  - `analysis_started_at`, `analysis_completed_at`

### 4.2 Chunk‑Level Table (Optional but Recommended)

**Table: `call_analysis_chunks`**

- `id` (UUID, PK)
- `job_id` (UUID, FK → `call_analysis_jobs.id`)
- `chunk_index` (INT)
- `chunk_start_token` (INT, approximate)
- `chunk_end_token` (INT, approximate)
- `chunk_analysis` (JSONB) – AI output for this chunk
- `created_at`

Benefits:
- Easier debugging of AI outputs by segment.
- Ability to re‑run analysis on specific chunks.
- Basis for “sentiment over time” charts.

### 4.3 Transcript Storage Strategy

Transcripts can be **very large**, so we store them in object storage:

- Path example: `s3://scribe/transcripts/{call_id}.json`.
- JSON structure:
  ```json
  {
    "call_id": "abc123",
    "language": "en-US",
    "segments": [
      {
        "speaker": "Agent",
        "start": 0.0,
        "end": 5.3,
        "text": "Hi everyone, thanks for joining today's demo."
      }
    ]
  }
  ```
- In `call_analysis_jobs` we store only:
  - `transcript_uri` (pointer)
  - Optional short `preview` text in `analysis_summary`.

This keeps the database lean and leverages existing blob infrastructure.

---

## 5. Public REST API Design

### 5.1 Endpoint

**`GET /api/v1/calls/{call_id}/analysis`**

Purpose: Return the **current status** and **results** of analysis for a given call.

### 5.2 Response Shape

Example successful response:

```json
{
  "call_id": "abc123",
  "status": "COMPLETED",
  "audio_uri": "s3://calls/audio/abc123.mp3",
  "duration_seconds": 3620,
  "transcript": {
    "available": true,
    "uri": "s3://scribe/transcripts/abc123.json",
    "preview": "Hi everyone, thanks for joining today's demo...",
    "language": "en-US"
  },
  "analysis": {
    "overall_sentiment": "positive",
    "sentiment_score": 0.78,
    "sentiment_over_time": [
      { "time_range": "0-10m", "sentiment": "neutral", "score": 0.1 },
      { "time_range": "10-30m", "sentiment": "positive", "score": 0.7 }
    ],
    "topics": [
      { "label": "Pricing", "mentions": 12 },
      { "label": "Feature requests", "mentions": 6 }
    ],
    "action_items": [
      {
        "owner": "AE",
        "description": "Send updated pricing proposal by Friday",
        "due_date": "2025-12-12"
      }
    ]
  },
  "error": {
    "code": null,
    "message": null
  },
  "timestamps": {
    "created_at": "2025-12-07T10:10:01Z",
    "transcription_started_at": "2025-12-07T10:10:10Z",
    "analysis_started_at": "2025-12-07T10:13:00Z",
    "completed_at": "2025-12-07T10:20:00Z"
  }
}
```

### 5.3 Behaviour by Status

- If no job exists for `call_id`:
  - **404 Not Found**
  - Body: `{ "error": "CALL_NOT_FOUND" }`.

- If job exists:
  - `PENDING` / `TRANSCRIBING`:
    - `status` reflects current state.
    - `transcript.available = false`.
    - `analysis = null`.
  - `ANALYZING`:
    - `transcript.available = true`.
    - `analysis` may be `null` or contain a `partial: true` flag (configurable).
  - `COMPLETED`:
    - `analysis` fully populated as above.
  - Failure states:
    - `TRANSCRIPTION_FAILED` or `ANALYSIS_FAILED`.
    - `error.code` and `error.message` populated with safe diagnostic information.

### 5.4 Auth & Access Control

- JWT / OAuth2 tokens validated at API gateway or inside `scribe-service`.
- Authorisation rules (for v1):
  - Caller must be in the same account/organisation as the `call_id` owner.
  - Admin/service roles may bypass some checks for internal dashboards.

---

## 6. Long Transcript Handling (8k‑Token Limit)

**Constraint:** AI analysis API accepts at most **8,000 tokens** per request  
(roughly 6k–7k tokens of transcript once we include prompt tokens).

We use a **hierarchical chunking and aggregation** strategy.

### 6.1 Pre‑processing & Token Estimation

1. **Normalize transcript:**
   - Split into “utterances” or “segments” based on speaker and time.
2. **Estimate tokens:**
   - Use a fast approximate tokenizer (or heuristic like ~4 characters per token).
3. **Create ordered chunks:**
   - Sequentially pack segments into chunks until the estimated tokens reach a safe cap, e.g. **6,500 tokens**.
   - Respect natural boundaries:
     - End chunks at pauses, speaker changes, or “topic break” hints from the transcript vendor if available.

Each chunk `i` is represented as:

```json
{
  "chunk_index": 0,
  "start_time": 0,
  "end_time": 600,
  "text": "…",
  "approx_tokens": 6400
}
```

### 6.2 Per‑Chunk AI Analysis

For each chunk:

- Call `/api/v1/analyze` with:
  - `chunk_text`
  - `chunk_index`
  - Optional metadata (call_id, language, time range).
- The model returns **structured JSON** with fields like:
  - `summary`
  - `sentiment_label` and `sentiment_score`
  - `topics` – list of `{ label, mentions }`
  - `action_items` – list of `{ owner?, description, due_date? }`
- Store this result in `call_analysis_chunks.chunk_analysis`.

### 6.3 Aggregation Into a Global Result

After all chunks complete:

1. **Sentiment:**
   - Compute a length‑weighted average of `sentiment_score` across chunks.
   - Map final score to a label:
     - > 0.2 → positive
     - < -0.2 → negative
     - otherwise → neutral
   - Build a simple **sentiment‑over‑time** series: one point per chunk.

2. **Topics:**
   - Merge topics from all chunks:
     - Normalise labels (“Pricing” vs “Price discussion” → “Pricing”).
     - Sum `mentions`.
     - Optionally keep example quotes or time ranges.

3. **Action Items:**
   - Concatenate all chunk‑level `action_items`.
   - Deduplicate similar items (heuristic string matching or IDs if returned by the model).

4. **Overall Summary:**
   - Option A (simple, no extra AI call):
     - Concatenate chunk summaries into a condensed summary with simple rules (e.g., first N characters).
   - Option B (better quality):
     - Call `/api/v1/analyze` again in a special “summarise summaries” mode:
       - Input: list of chunk summaries (short text).
       - Output: one global summary and refined topics.
     - This fits well within the 8k‑token limit.

5. **Persist Final Result:**
   - Store aggregated object in `call_analysis_jobs.analysis_summary`.
   - Set job status → `COMPLETED`.

### 6.4 Failure Handling & Partial Results

- If a chunk repeatedly fails:
  - Default: mark job as `ANALYSIS_FAILED` and surface error.
  - Alternative (configurable): skip the failed chunk, mark job as `COMPLETED_WITH_WARNINGS`.
- Partial results:
  - Even on failure, per‑chunk data stored so engineering can inspect.
  - API may expose a `warnings` array if we choose to show partial data in the future.

---

## 7. Observability & Operations

### 7.1 Logging

- Structured logs (JSON) with:
  - `call_id`
  - `job_id`
  - `stage` (ingestion, transcription, analysis)
  - `status_change`
  - `vendor_error_code` (if relevant)
- Useful for debugging and audit trails.

### 7.2 Metrics

Export Prometheus‑style metrics, e.g.:

- Counters:
  - `scribe_jobs_created_total`
  - `scribe_jobs_completed_total`
  - `scribe_jobs_failed_total`
- Histograms:
  - `scribe_transcription_duration_seconds`
  - `scribe_analysis_duration_seconds`
  - `scribe_total_job_duration_seconds`
- Gauges:
  - `scribe_active_jobs`
  - `scribe_queue_backlog{queue="transcription|analysis"}`

These metrics enable SLO/SLA tracking and early alerts if vendors slow down.

### 7.3 Tracing

- Use OpenTelemetry if available:
  - Each job gets a trace spanning ingestion → transcription → analysis.
  - Spans for each vendor call and database operation.
- Traces make it easy to pinpoint bottlenecks.

### 7.4 Ops & Runbooks

- Runbooks should cover:
  - How to reprocess a job from a given state.
  - What to do if transcription vendor is down.
  - How to handle DLQ messages.
  - How to roll out new analysis models with minimal disruption.

---

## 8. Risks, Assumptions & Dependencies

### 8.1 Key Risks

1. **Transcription Vendor Issues**
   - Downtime, high latency, or quality problems.
   - Mitigation: retries, timeouts, health checks, clear error reporting.

2. **AI Analysis Rate Limits / Cost**
   - Many long calls → many chunk requests → high cost or throttling.
   - Mitigation:
     - Per‑call cost tracking.
     - Rate limiting at `scribe-service`.
     - Configurable maximum call duration per plan.

3. **Incorrect Token Estimation**
   - If we exceed the 8k limit, requests may fail.
   - Mitigation:
     - Conservative token cap (e.g., 6.5k for transcript).
     - Use the same tokenizer as the AI service if possible.

4. **Data Privacy**
   - Transcripts may contain sensitive information.
   - Mitigation:
     - Encryption in transit and at rest.
     - Access control at service and DB level.
     - Optional PII redaction before sending text to the AI model.

### 8.2 Assumptions

- Audio files are already reliably uploaded and accessible via `audio_uri`.
- A message broker and object storage are already part of the platform.
- The AI analysis API:
  - Is synchronous HTTP.
  - Has a clear JSON contract.
  - Enforces the 8k-token limit.
- AuthN/AuthZ mechanisms already exist and can be reused.

### 8.3 Dependencies

- **AI team:**
  - Define `/api/v1/analyze` contract and modes (“chunk analysis”, “summary aggregation”).
  - Provide tokenisation guidance and rate limits.
- **Platform / DevOps:**
  - Provision topics/queues, Postgres DB, buckets, and CI/CD pipelines.
- **Product / Frontend:**
  - Define exactly which fields are surfaced in the UI.
  - Decide if partial results (e.g., transcript before analysis) should be visible.

---

## 9. Open Questions for Stakeholders

These are questions to align with PM / AI / Frontend before implementation:

1. **SLA & UX**
   - What is the expected “upload → analysis completed” SLA for typical 30–60 minute calls?
   - Do we need to explicitly support **partial results** in the UI?

2. **Notifications**
   - Should `scribe-service` trigger webhooks directly to customers, or will a separate Notification service handle that?

3. **Retention & Compliance**
   - How long should we store transcripts and analyses (per plan / per customer)?
   - Are there regulatory constraints (e.g., data residency, deletion on request)?

4. **Feature Depth**
   - For v1, is an **overall sentiment + topics + action items** view enough?
   - Or do we also need per‑speaker breakdowns and more advanced analytics?

5. **Error Visibility**
   - For hard failures (e.g., corrupted audio), what error message should end users see?
   - Should the UI expose “retry analysis” actions, or is this only an internal operation?

This plan describes how to build **scribe-service** as a robust, event‑driven microservice that safely orchestrates transcription and AI analysis of long call recordings, while respecting an 8k‑token limit and providing a clean REST interface to the rest of the NexusFlow platform.
