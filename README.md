# Project Scribe – AI Call Analyzer
## Backend Service Architecture Plan

---

## A. High-Level Effort Estimate

**Scope:** Design and implement a new "Scribe Service" microservice that processes uploaded call recordings asynchronously through transcription and AI analysis, handles the 8,000-token input constraint, and exposes results via a REST API integrated into the existing NexusFlow platform.

**Estimate (for one backend engineer):**

**~12–15 working days (~2.5–3 weeks)** for a production-ready MVP.

**Breakdown:**

| Task Area | Effort | Notes |
|-----------|--------|-------|
| Service scaffolding, CI/CD, infrastructure wiring | 2–3 days | Repo setup, Docker/K8s config, deployment pipelines |
| Message queue integration & job state machine | 2–3 days | Kafka/RabbitMQ consumers/producers, idempotent handlers |
| Transcription vendor integration | 3 days | API client, async job polling, retry logic, error handling |
| AI analysis integration + long-transcript handling | 3–4 days | Chunking strategy, multi-call orchestration, aggregation |
| Data model, storage, REST API, authentication | 2–3 days | Postgres schema, repository layer, API endpoint, auth integration |
| Observability, metrics, logging, documentation | 1–2 days | Prometheus metrics, structured logging, runbooks |

**Key complexity drivers:**

- Implementing a robust long-transcript strategy to respect the 8k-token limit while maintaining analysis quality
- Coordinating multiple asynchronous stages (audio upload → transcription → chunked analysis → aggregation)
- Building resilience around external API dependencies (transcription vendor, AI analysis service)
- Ensuring idempotent message processing across distributed workers

---

## B. Thought Process & Plan

### 1. System Architecture Design

#### 1.1 Components

**New microservice: `scribe-service`**

A standalone service deployed as a containerized application (Docker on Kubernetes) written in Go or Python, depending on team preference and existing infrastructure patterns.

**External integrations:**

- **Message Broker (Kafka or RabbitMQ):** Event-driven communication
  - Consumes: `call.audio.uploaded` events from upstream services
  - Produces: `call.analysis.completed` events for downstream consumers
- **Object Storage (S3-compatible):** Stores audio files and large transcript blobs
- **Transcription Vendor API:** Third-party service (e.g., AssemblyAI, AWS Transcribe, Deepgram)
- **Internal AI Analysis API:** `POST /api/v1/analyze` endpoint with 8k-token limit
- **PostgreSQL:** Primary datastore for job metadata, state, and structured analysis results (using JSONB for flexibility)
- **Redis (optional for v1):** Caching layer for hot status lookups and rate limiting

**High-level flow:**

1. Upstream service uploads audio file and publishes `call.audio.uploaded` event
2. Scribe service ingestion consumer creates job record in Postgres and enqueues transcription work
3. Transcription workers call vendor API, store transcript, enqueue analysis work
4. Analysis workers apply chunking strategy, call AI API multiple times, aggregate results
5. Service updates job status and emits `call.analysis.completed` event
6. Clients poll `GET /api/v1/calls/{call_id}/analysis` or react to completion events

#### 1.2 Asynchronous Workflow & Job State Machine

**State machine design:**

We manage job lifecycle through explicit states stored in PostgreSQL, ensuring idempotent processing and clear failure handling.

**States:**

- `PENDING` – Job created, awaiting transcription
- `TRANSCRIBING` – Audio sent to transcription vendor, processing in progress
- `TRANSCRIPTION_FAILED` – Permanent transcription failure after retries
- `ANALYZING` – Transcript obtained, AI analysis in progress
- `ANALYSIS_FAILED` – Permanent analysis failure after retries
- `COMPLETED` – Full analysis available

**State transitions:**

```
PENDING → TRANSCRIBING → ANALYZING → COMPLETED
                ↓              ↓
        TRANSCRIPTION_FAILED  ANALYSIS_FAILED
```

**Message topics/queues (Kafka-style):**

- **Inbound:** `call.audio.uploaded` – Domain event from upstream services
  ```json
  {
    "call_id": "abc123",
    "audio_uri": "s3://calls/audio/abc123.mp3",
    "user_id": "u-001",
    "duration_seconds": 3600,
    "metadata": { "account_id": "acct-456" }
  }
  ```

- **Internal work queues:**
  - `scribe.transcription.requests` – Transcription work items
  - `scribe.analysis.requests` – Analysis work items

- **Outbound:** `call.analysis.completed` – Domain event for downstream consumers
  ```json
  {
    "call_id": "abc123",
    "status": "COMPLETED",
    "completed_at": "2025-12-07T10:20:00Z",
    "error_code": null
  }
  ```

**Processing stages:**

**Stage 1: Ingestion Consumer**

- Subscribes to `call.audio.uploaded`
- Upserts row in `call_analysis_jobs`:
  - `call_id`, `audio_uri`, `status = PENDING`, timestamps, `user_id`
- Enqueues message to `scribe.transcription.requests`

**Stage 2: Transcription Worker Pool**

- Consumes from `scribe.transcription.requests`
- Updates job status → `TRANSCRIBING`
- Calls transcription vendor:
  - **Async pattern preferred:** Submit audio_uri, receive transcription_job_id, poll for completion or handle webhook
  - **Handles vendor-specific formats and errors**
- On success:
  - Fetches complete transcript
  - Stores transcript in object storage (`s3://bucket/transcripts/{call_id}.json`)
  - Updates job with `transcript_uri`, `language`, `duration_seconds`
  - Enqueues message to `scribe.analysis.requests`
- On failure:
  - Applies exponential backoff retries (e.g., 3 attempts with 2x backoff)
  - After max retries: marks job as `TRANSCRIPTION_FAILED`, stores error details
  - Emits `call.analysis.completed` event with failure status

**Stage 3: Analysis Worker Pool**

- Consumes from `scribe.analysis.requests`
- Updates job status → `ANALYZING`
- Loads full transcript from object storage
- Applies long-transcript chunking strategy (detailed in section 3)
- Calls AI analysis API multiple times as needed
- Aggregates per-chunk results into final structured analysis
- Persists results in `analysis_summary` JSONB field
- Updates job status → `COMPLETED`
- Emits `call.analysis.completed` event

**Idempotency and fault tolerance:**

- All state transitions are idempotent: workers can safely reprocess messages
- At-least-once delivery semantics: workers check current job state before processing
- Dead-letter queues (DLQ) capture poison messages after max retry attempts
- Each worker logs correlation IDs (call_id, job_id) for distributed tracing

**Separation of concerns:**

We assume a separate Notification Service handles downstream actions (emails, webhooks, real-time UI updates) by consuming `call.analysis.completed` events. The Scribe Service focuses on processing pipeline and read API.

#### 1.3 Data Storage Strategy

**a. Relational Job Metadata (PostgreSQL)**

**Primary table: `call_analysis_jobs`**

```sql
CREATE TABLE call_analysis_jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    call_id VARCHAR(255) NOT NULL UNIQUE,
    audio_uri VARCHAR(1024) NOT NULL,
    user_id VARCHAR(255),
    account_id VARCHAR(255),
    
    status VARCHAR(50) NOT NULL,
    -- PENDING, TRANSCRIBING, TRANSCRIPTION_FAILED, 
    -- ANALYZING, ANALYSIS_FAILED, COMPLETED
    
    transcript_uri VARCHAR(1024),
    language VARCHAR(10),
    duration_seconds INTEGER,
    
    analysis_summary JSONB,
    -- Structure: {
    --   overall_sentiment: "positive"|"neutral"|"negative",
    --   sentiment_score: 0.78,
    --   sentiment_over_time: [{time_range, sentiment, score}],
    --   topics: [{label, mentions, examples}],
    --   action_items: [{owner, description, due_date}]
    -- }
    
    error_code VARCHAR(100),
    error_message TEXT,
    
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    transcription_started_at TIMESTAMP,
    transcription_completed_at TIMESTAMP,
    analysis_started_at TIMESTAMP,
    analysis_completed_at TIMESTAMP,
    
    INDEX idx_call_id (call_id),
    INDEX idx_user_id (user_id),
    INDEX idx_status (status),
    INDEX idx_created_at (created_at)
);
```

**Optional table: `call_analysis_chunks`**

```sql
CREATE TABLE call_analysis_chunks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id UUID NOT NULL REFERENCES call_analysis_jobs(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    chunk_start_token INTEGER,
    chunk_end_token INTEGER,
    time_range VARCHAR(50), -- e.g., "0-10m"
    chunk_analysis JSONB NOT NULL,
    -- Per-chunk AI output: {summary, sentiment, topics, action_items}
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    UNIQUE (job_id, chunk_index),
    INDEX idx_job_id (job_id)
);
```

**Benefits of this schema:**

- Per-chunk storage enables debugging individual segments
- Supports future features like sentiment-over-time visualization
- Allows selective re-analysis of specific chunks if AI model improves
- JSONB provides schema flexibility without additional datastore complexity

**Why PostgreSQL?**

- Strong consistency, ACID guarantees, and mature indexing
- JSONB columns offer flexibility for evolving analysis structures
- Single datastore simplifies operations compared to mixing in MongoDB or similar
- Excellent query performance for status lookups and filtering by user/account
- Team likely already has operational expertise

**b. Large Text Storage (Transcripts)**

Transcripts can exceed hundreds of KB. Two options:

**Option 1:** Store directly in Postgres
- Add `transcript TEXT` column to `call_analysis_jobs`
- **Pros:** Simple, single datastore
- **Cons:** Increases row size, impacts table scans and backups

**Option 2 (recommended):** Store in object storage
- Save transcript as `s3://bucket/call_transcripts/{call_id}.json`
- Store only the URI pointer in `transcript_uri` column
- **Pros:** 
  - Keeps database lean and performant
  - Leverages existing blob infrastructure
  - Enables streaming access for very large transcripts
  - Can cache condensed preview (first 500 chars) in DB if needed
- **Cons:** Requires additional API call to fetch full transcript

**Decision:** Use object storage (Option 2) for scalability, given that audio files already use blob storage and transcripts may reach 100KB+ for hour-long calls.

**Transcript storage format:**

```json
{
  "call_id": "abc123",
  "language": "en-US",
  "duration_seconds": 3620,
  "segments": [
    {
      "speaker": "Agent",
      "start_time": 0.0,
      "end_time": 5.3,
      "text": "Hi everyone, thanks for joining today's demo."
    },
    {
      "speaker": "Customer",
      "start_time": 5.5,
      "end_time": 12.8,
      "text": "Thanks for having us. We're excited to learn more about the pricing options."
    }
  ]
}
```

#### 1.4 REST API Design

**Endpoint:** `GET /api/v1/calls/{call_id}/analysis`

**Purpose:** Return current status and results for a given call's analysis.

**Response schema:**

```json
{
  "call_id": "abc123",
  "status": "COMPLETED",
  "audio_uri": "s3://calls/audio/abc123.mp3",
  "duration_seconds": 3620,
  
  "transcript": {
    "available": true,
    "uri": "s3://calls/transcripts/abc123.json",
    "preview": "Hi everyone, thanks for joining today's demo. Thanks for having us...",
    "language": "en-US"
  },
  
  "analysis": {
    "overall_sentiment": "positive",
    "sentiment_score": 0.78,
    "sentiment_over_time": [
      {
        "time_range": "0-10m",
        "sentiment": "neutral",
        "score": 0.1
      },
      {
        "time_range": "10-30m",
        "sentiment": "positive",
        "score": 0.7
      },
      {
        "time_range": "30-60m",
        "sentiment": "positive",
        "score": 0.9
      }
    ],
    "topics": [
      {
        "label": "Pricing",
        "mentions": 12,
        "example": "We need clarity on the enterprise tier costs..."
      },
      {
        "label": "Feature requests",
        "mentions": 6,
        "example": "Can the API support webhooks for real-time updates?"
      }
    ],
    "action_items": [
      {
        "owner": "AE",
        "description": "Send updated pricing proposal by Friday",
        "due_date": "2025-12-12"
      },
      {
        "owner": "Engineering",
        "description": "Investigate webhook integration feasibility",
        "due_date": null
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
    "transcription_completed_at": "2025-12-07T10:12:45Z",
    "analysis_started_at": "2025-12-07T10:13:00Z",
    "completed_at": "2025-12-07T10:20:00Z"
  }
}
```

**Behavior by status:**

**Call ID not found:**
- **HTTP 404 Not Found**
- Response body:
  ```json
  {
    "error": {
      "code": "CALL_NOT_FOUND",
      "message": "No analysis job found for call_id: abc123"
    }
  }
  ```

**Status: `PENDING` or `TRANSCRIBING`**
- `status` reflects current state
- `transcript.available = false`
- `analysis` field is `null`
- Timestamps show progress

**Status: `ANALYZING`**
- `transcript.available = true`
- `transcript.uri` populated
- `analysis` may be:
  - `null` (not yet available), or
  - Include a `partial: true` flag with preliminary results (configurable based on product requirements)

**Status: `COMPLETED`**
- Full `analysis` object populated
- `completed_at` timestamp present
- All fields available

**Status: `TRANSCRIPTION_FAILED` or `ANALYSIS_FAILED`**
- `error.code` populated (e.g., `"VENDOR_TIMEOUT"`, `"AI_MODEL_ERROR"`)
- `error.message` contains safe diagnostic info (no sensitive vendor details)
- `transcript` and `analysis` reflect progress before failure

**Future enhancements:**
- Query parameter `?include_transcript=false` to reduce payload size
- Query parameter `?include_chunks=true` to expose per-chunk analysis for debugging

**Authentication & Authorization:**

- Integrate with existing auth system (JWT tokens, API gateway context)
- Authorization rules:
  - User must belong to same account/organization as `call_id`
  - Service-to-service calls authenticated via API keys or mTLS
  - Admin roles can access any call for support purposes
- Return **403 Forbidden** if user lacks access to requested call

---

### 2. Task Breakdown

This section breaks down the implementation into epics and key tasks, suitable for sprint planning and parallel workstreams where possible.

#### Epic 1: Service Bootstrap & Infrastructure (2–3 days)

**Tasks:**
- Initialize `scribe-service` repository with chosen language (Go/Python)
- Set up project structure, dependency management, configuration framework
- Create Dockerfile with multi-stage build for optimal image size
- Create Kubernetes manifests (Deployment, Service, ConfigMap, Secrets)
- Configure CI/CD pipeline:
  - Linting, unit tests, integration tests
  - Automated deployment to staging environment
  - Deployment approval flow for production
- Set up environment-specific configuration (dev, staging, prod)

**Outputs:** Deployable service skeleton, automated build/deploy pipeline

#### Epic 2: Data Model & Persistence Layer (2–3 days)

**Tasks:**
- Design and review Postgres schema (`call_analysis_jobs`, `call_analysis_chunks`)
- Implement database migrations (using Flyway, Alembic, or similar)
- Build repository/DAO layer:
  - CRUD operations for jobs and chunks
  - Atomic state transitions with optimistic locking
  - Query methods: `findByCallId`, `findByUserIdAndStatus`, etc.
- Write unit tests for data access layer
- Implement object storage client wrapper (S3 SDK)
  - Upload/download transcript blobs
  - Presigned URL generation for secure access

**Outputs:** Schema migrations, tested repository layer, storage utilities

#### Epic 3: Messaging & Job State Management (2–3 days)

**Tasks:**
- Define message schemas (JSON/Avro/Protobuf) for all topics
- Implement Kafka/RabbitMQ consumer framework:
  - `call.audio.uploaded` consumer (ingestion)
  - `scribe.transcription.requests` consumer (transcription worker)
  - `scribe.analysis.requests` consumer (analysis worker)
- Implement producer for `call.analysis.completed` events
- Build idempotent message handlers with:
  - Duplicate detection (based on message ID or call_id state)
  - Graceful handling of out-of-order messages
- Implement retry logic with exponential backoff
- Configure dead-letter queues and poison message handling
- Write integration tests with embedded Kafka/RabbitMQ

**Outputs:** Robust message processing framework, tested consumers/producers

#### Epic 4: Transcription Vendor Integration (3 days)

**Tasks:**
- Research and select transcription vendor (AssemblyAI, AWS Transcribe, Deepgram)
- Implement vendor-specific API client:
  - Submit transcription job (synchronous or asynchronous)
  - Poll for job completion or handle webhook callbacks
  - Parse vendor response format into internal model
- Implement error handling:
  - Distinguish transient (retry) vs permanent (fail) errors
  - Map vendor error codes to internal error taxonomy
  - Timeout handling (vendor may be slow or unresponsive)
- Implement circuit breaker pattern to prevent cascading failures
- Add vendor-specific observability (latency, error rate, cost tracking)
- Write integration tests with vendor sandbox/mock

**Outputs:** Reliable transcription client, comprehensive error handling

#### Epic 5: AI Analysis & Long-Transcript Handling (3–4 days)

**Tasks:**
- Implement token estimation:
  - Integrate tokenizer matching AI model (tiktoken for GPT models, or vendor-provided)
  - Build fast approximation fallback (~4 chars/token)
- Implement transcript chunking logic:
  - Split transcript into chunks respecting 6,500–7,000 token limit
  - Align chunk boundaries with speaker turns, pauses, or topic shifts
  - Preserve speaker and timing metadata in chunks
- Implement AI analysis API client:
  - Call `POST /api/v1/analyze` with chunk + metadata
  - Parse structured JSON response (sentiment, topics, action items)
  - Handle rate limits, timeouts, model errors
- Implement per-chunk analysis orchestration:
  - Process chunks sequentially or in small parallel batches
  - Store per-chunk results in `call_analysis_chunks` table
  - Track progress (chunks completed / total chunks)
- Implement aggregation logic:
  - Sentiment: weighted average across chunks, map to label
  - Topics: merge and deduplicate, normalize labels
  - Action items: concatenate and deduplicate
  - Summary: optional second-stage AI call to synthesize chunk summaries
- Write comprehensive tests with synthetic transcripts of varying lengths

**Outputs:** Complete long-transcript strategy, tested chunking and aggregation

#### Epic 6: Public REST API & Auth (2–3 days)

**Tasks:**
- Implement `GET /api/v1/calls/{call_id}/analysis` endpoint:
  - Load job from database
  - Check authorization (user access to call)
  - Build response JSON from job + analysis data
  - Handle all status states consistently
- Integrate with existing authentication mechanism:
  - JWT validation or API gateway integration
  - Extract user context (user_id, account_id, roles)
- Implement authorization checks:
  - User belongs to same account as call
  - Service accounts have broader access
- Implement request validation and error handling:
  - Invalid call_id format
  - Missing authorization header
  - Database connection errors
- Add API rate limiting (per-user or per-account)
- Write API integration tests covering all status flows

**Outputs:** Secure, well-tested REST API endpoint

#### Epic 7: Observability, Operations & QA (1–2 days)

**Tasks:**
- Implement structured logging:
  - JSON format with correlation IDs (call_id, job_id, trace_id)
  - Log levels (DEBUG, INFO, WARN, ERROR)
  - Sensitive data redaction
- Export Prometheus metrics:
  - Counters: `scribe_jobs_created_total`, `scribe_jobs_completed_total{status}`
  - Histograms: `scribe_transcription_duration_seconds`, `scribe_analysis_duration_seconds`
  - Gauges: `scribe_active_jobs`, `scribe_queue_backlog{queue}`
- Implement OpenTelemetry distributed tracing (optional but valuable):
  - Trace spans across ingestion → transcription → analysis
  - Include external API calls as child spans
- Create Grafana dashboards for key metrics
- Set up alerts:
  - High error rates
  - Queue backlog growth
  - Long-running jobs (potential stuck workers)
- Write operational runbooks:
  - How to reprocess a failed job
  - How to handle vendor outages
  - How to drain queues for maintenance
- Conduct load testing:
  - Synthetic audio files of varying lengths
  - Concurrent job submissions
  - Measure throughput and latency under load
- Prepare handover documentation

**Outputs:** Production-ready observability, runbooks, performance benchmarks

---

### 3. Key Challenge: The "Long Transcript" Problem

**Constraint:** The AI Analysis service accepts a maximum of **8,000 tokens** per request. However, a 1-hour call can produce transcripts of **40,000–50,000 tokens**, far exceeding this limit.

**Goal:** Process long transcripts while respecting the token limit and producing a coherent, high-quality analysis that captures overall sentiment, key topics, and actionable items.

#### 3.1 Design Principles

1. **Respect token limits with safety margin:** Target 6,500–7,000 tokens per chunk to account for prompt overhead, system messages, and formatting
2. **Maintain semantic coherence:** Chunk boundaries should align with natural conversation breaks (speaker changes, topic shifts, pauses) to preserve context
3. **Preserve analysis quality:** Aggregation strategy must produce results comparable to analyzing the entire transcript as a single unit
4. **Simplify consumer interface:** Clients should receive a single, unified analysis regardless of how many AI calls were required
5. **Enable debugging and iteration:** Store per-chunk results to support troubleshooting and future model improvements

#### 3.2 Strategy: Hierarchical Chunking & Aggregation

Our approach involves four stages: preprocessing, per-chunk analysis, persistence, and global aggregation.

**Stage 1: Preprocessing & Token Estimation**

```python
# Pseudocode for chunking logic

def chunk_transcript(transcript, max_tokens=6500):
    """
    Split transcript into chunks respecting token limit and semantic boundaries.
    """
    tokenizer = get_tokenizer()  # Use same tokenizer as AI model
    chunks = []
    current_chunk = []
    current_token_count = 0
    
    for segment in transcript['segments']:
        segment_text = f"{segment['speaker']}: {segment['text']}"
        segment_tokens = tokenizer.count_tokens(segment_text)
        
        # If adding this segment exceeds limit, finalize current chunk
        if current_token_count + segment_tokens > max_tokens:
            if current_chunk:  # Ensure we have content
                chunks.append({
                    'chunk_index': len(chunks),
                    'segments': current_chunk,
                    'start_time': current_chunk[0]['start_time'],
                    'end_time': current_chunk[-1]['end_time'],
                    'token_count': current_token_count
                })
                current_chunk = []
                current_token_count = 0
        
        current_chunk.append(segment)
        current_token_count += segment_tokens
    
    # Add final chunk
    if current_chunk:
        chunks.append({
            'chunk_index': len(chunks),
            'segments': current_chunk,
            'start_time': current_chunk[0]['start_time'],
            'end_time': current_chunk[-1]['end_time'],
            'token_count': current_token_count
        })
    
    return chunks
```

**Key implementation details:**

- Use the **same tokenizer** as the AI model (e.g., `tiktoken` for GPT models) for accurate counts
- Fallback to fast approximation (~4 characters per token) if tokenizer unavailable
- Chunk at speaker turn boundaries to maintain conversational flow
- Include speaker and time metadata in each chunk
- Log chunk statistics (count, token distribution) for monitoring

**Stage 2: Per-Chunk AI Analysis**

For each chunk, call the AI Analysis API with structured input:

```python
def analyze_chunk(chunk, call_id, language):
    """
    Send chunk to AI analysis API and parse structured response.
    """
    request_payload = {
        'text': format_chunk_text(chunk['segments']),
        'metadata': {
            'call_id': call_id,
            'chunk_index': chunk['chunk_index'],
            'time_range': f"{chunk['start_time']}-{chunk['end_time']}s",
            'language': language
        },
        'output_format': 'structured',  # Request JSON response
        'fields': ['summary', 'sentiment', 'topics', 'action_items']
    }
    
    response = http_client.post(
        '/api/v1/analyze',
        json=request_payload,
        timeout=30  # Set appropriate timeout
    )
    
    return response.json()
    # Expected response:
    # {
    #   "summary": "Discussion focused on pricing tiers...",
    #   "sentiment": {"label": "positive", "score": 0.72},
    #   "topics": [
    #     {"label": "Pricing", "mentions": 8, "examples": ["enterprise tier", "volume discounts"]},
    #     {"label": "Integration", "mentions": 3, "examples": ["API webhooks"]}
    #   ],
    #   "action_items": [
    #     {"owner": "AE", "description": "Send pricing proposal", "due_date": "2025-12-12"}
    #   ]
    # }
```

**Error handling for chunk analysis:**

- **Transient errors (5xx, timeouts):** Retry with exponential backoff (3 attempts)
- **Permanent errors (4xx, invalid response):** Log error, store in chunk record
- **Rate limiting (429):** Implement backoff and respect Retry-After headers
- **Partial failure policy:**
  - Default: If any chunk fails after retries, mark entire job as `ANALYSIS_FAILED`
  - Configurable: Allow job to complete with warnings, excluding failed chunks from aggregation

**Stage 3: Chunk-Level Persistence**

Store each chunk's analysis result in the `call_analysis_chunks` table:

```python
def persist_chunk_analysis(job_id, chunk, analysis_result):
    """
    Store per-chunk analysis for debugging and advanced features.
    """
    db.insert('call_analysis_chunks', {
        'job_id': job_id,
        'chunk_index': chunk['chunk_index'],
        'chunk_start_token': 0,  # Approximate
        'chunk_end_token': chunk['token_count'],
        'time_range': f"{chunk['start_time']}-{chunk['end_time']}s",
        'chunk_analysis': analysis_result  # JSONB column
    })
```

**Benefits:**
- Enables debugging individual chunks if analysis seems incorrect
- Supports future "sentiment over time" visualizations
- Allows re-analysis of specific chunks if AI model is updated
- Facilitates A/B testing different aggregation strategies

**Stage 4: Global Aggregation**

After all chunks complete, synthesize results into a unified analysis:

```python
def aggregate_chunk_results(chunks_analysis):
    """
    Combine per-chunk results into final analysis.
    """
    # 1. Aggregate sentiment
    total_tokens = sum(c['token_count'] for c in chunks_analysis)
    weighted_sentiment = sum(
        c['analysis']['sentiment']['score'] * c['token_count']
        for c in chunks_analysis
    ) / total_tokens
    
    overall_sentiment_label = (
        'positive' if weighted_sentiment > 0.3 else
        'negative' if weighted_sentiment < -0.3 else
        'neutral'
    )
    
    # Build sentiment over time series
    sentiment_over_time = [
        {
            'time_range': f"{c['start_time']}-{c['end_time']}s",
            'sentiment': c['analysis']['sentiment']['label'],
            'score': c['analysis']['sentiment']['score']
        }
        for c in chunks_analysis
    ]
    
    # 2. Merge topics
    topics_map = {}
    for chunk in chunks_analysis:
        for topic in chunk['analysis']['topics']:
            label = normalize_topic_label(topic['label'])
            if label not in topics_map:
                topics_map[label] = {
                    'label': label,
                    'mentions': 0,
                    'examples': []
                }
            topics_map[label]['mentions'] += topic['mentions']
            topics_map[label]['examples'].extend(topic.get('examples', []))
    
    # Keep top N examples per topic
    topics = [
        {
            'label': t['label'],
            'mentions': t['mentions'],
            'example': t['examples'][0] if t['examples'] else None
        }
        for t in sorted(topics_map.values(), key=lambda x: -x['mentions'])
    ]
    
    # 3. Deduplicate action items
    action_items = []
    seen_descriptions = set()
    for chunk in chunks_analysis:
        for item in chunk['analysis']['action_items']:
            # Simple deduplication by description similarity
            desc_key = item['description'].lower().strip()
            if desc_key not in seen_descriptions:
                action_items.append(item)
                seen_descriptions.add(desc_key)
    
    # 4. Generate overall summary (two options)
    
    # Option A: Simple concatenation (no additional AI call)
    chunk_summaries = [c['analysis']['summary'] for c in chunks_analysis]
    overall_summary = ' '.join(chunk_summaries)[:500]  # Truncate to preview length
    
    # Option B: Second-stage AI call for higher quality (recommended)
    # overall_summary = summarize_summaries(chunk_summaries, call_id)
    
    return {
        'overall_sentiment': overall_sentiment_label,
        'sentiment_score': weighted_sentiment,
        'sentiment_over_time': sentiment_over_time,
        'topics': topics,
        'action_items': action_items,
        'summary': overall_summary
    }

def normalize_topic_label(label):
    """
    Normalize topic labels to merge similar concepts.
    Examples: "Pricing" and "Price discussion" -> "Pricing"
    """
    # Implement heuristic normalization or use string similarity (Levenshtein)
    label_lower = label.lower().strip()
    
    # Common normalizations
    normalizations = {
        'price discussion': 'pricing',
        'costs': 'pricing',
        'feature request': 'feature requests',
        'api integration': 'integration',
        # Add more based on observed patterns
    }
    
    return normalizations.get(label_lower, label)
```

**Advanced: Second-Stage Summarization**

For higher-quality overall summaries, we can make an additional AI API call:

```python
def summarize_summaries(chunk_summaries, call_id):
    """
    Use AI model to synthesize chunk summaries into a coherent overall summary.
    This easily fits within the 8k token limit.
    """
    combined_text = '\n\n'.join([
        f"Segment {i+1}: {summary}"
        for i, summary in enumerate(chunk_summaries)
    ])
    
    request = {
        'text': combined_text,
        'metadata': {
            'call_id': call_id,
            'mode': 'meta_summary'  # Special mode for summary synthesis
        },
        'output_format': 'structured',
        'fields': ['overall_summary', 'key_topics']
    }
    
    response = http_client.post('/api/v1/analyze', json=request, timeout=30)
    return response.json()['overall_summary']
```

This two-stage approach (chunk analysis + meta-summary) produces the highest quality results while respecting token constraints.

#### 3.3 Concurrency & Throughput Management

**Sequential vs. parallel processing:**

- **Sequential (default):** Process chunks one at a time
  - Pros: Simple, predictable resource usage, easier debugging
  - Cons: Slower for very long calls (10+ chunks)
  
- **Limited parallelism (recommended):** Process 2–3 chunks concurrently
  - Pros: Faster analysis (2–3x speedup), respects AI API rate limits
  - Cons: More complex error handling, requires semaphore/worker pool
  
```python
async def analyze_all_chunks(chunks, call_id, concurrency=3):
    """
    Analyze multiple chunks with limited concurrency.
    """
    semaphore = asyncio.Semaphore(concurrency)
    
    async def analyze_with_semaphore(chunk):
        async with semaphore:
            return await analyze_chunk_async(chunk, call_id)
    
    results = await asyncio.gather(
        *[analyze_with_semaphore(chunk) for chunk in chunks],
        return_exceptions=True
    )
    
    # Handle any exceptions in results
    return [r for r in results if not isinstance(r, Exception)]
```

**Cost and rate limit considerations:**

- Track AI API usage per job: `total_chunks * avg_cost_per_call`
- Implement rate limiting at service level to prevent overwhelming AI API
- Add configurable max call duration per subscription tier (e.g., free tier: 30 min, pro tier: 90 min)
- Monitor and alert on high-cost jobs

#### 3.4 Handling Edge Cases

**Very short transcripts (< 1 chunk):**
- Process as single chunk, skip aggregation logic
- Still store in chunks table for consistency

**Extremely long transcripts (20+ chunks):**
- Consider whether to fail early or process in batches
- Log warning if transcript exceeds expected threshold (e.g., 60 minutes)
- Implement job timeout (e.g., max 10 minutes total analysis time)

**Chunk processing failures:**
- **Policy A (strict, default):** Mark entire job as `ANALYSIS_FAILED` if any chunk fails
- **Policy B (lenient, configurable):** Complete job with warnings, excluding failed chunks from aggregation
  - Add `warnings` array to analysis result
  - Set flag `analysis.partial = true`

**Token estimation errors:**
- If a chunk unexpectedly exceeds token limit:
  - Log error with chunk details
  - Retry with smaller chunk size (split offending chunk in half)
  - After 3 attempts, mark chunk as failed

---

### 4. Risks, Assumptions & Dependencies

#### 4.1 Top Risks

**Risk 1: Transcription Vendor Downtime or Latency**

- **Impact:** Jobs stuck in `TRANSCRIBING` state, user dissatisfaction, backlog buildup
- **Likelihood:** Medium (third-party SLAs typically 99.9%, but outages happen)
- **Mitigation:**
  - Implement retry logic with exponential backoff (3 attempts over 30 minutes)
  - Set aggressive timeouts (e.g., 5 minutes for vendor response)
  - Implement circuit breaker: if error rate > 50% over 5 minutes, temporarily halt submissions and alert ops
  - Provide clear error messages to users: "Transcription service temporarily unavailable, we'll retry automatically"
  - Monitor vendor status page and correlate with our error rates
- **Contingency:** Evaluate backup transcription vendors for future resilience

**Risk 2: AI Analysis API Rate Limits or Performance Issues**

- **Impact:** Long queue times for analysis, failed jobs due to timeouts, cost overruns
- **Likelihood:** Medium-High (many concurrent long calls could spike request volume)
- **Mitigation:**
  - Implement service-level rate limiting: max N concurrent analysis jobs
  - Use queue-based backpressure: if analysis queue depth > threshold, slow down transcription completions
  - Set per-chunk timeout (30 seconds) and per-job timeout (10 minutes)
  - Negotiate SLA with AI team: expected latency, throughput, rate limits
  - Implement priority queues: paid customers or high-value calls processed first
  - Add cost tracking metrics: alert if daily AI API costs exceed budget
- **Contingency:** Implement analysis request batching if AI team supports it

**Risk 3: Cost Explosion from Long Calls**

- **Impact:** Budget overruns, need to restrict feature access, pressure to optimize prematurely
- **Likelihood:** Medium (depends on customer behavior and pricing model)
- **Mitigation:**
  - Set maximum analyzable call duration per subscription tier:
    - Free: 30 minutes
    - Pro: 60 minutes
    - Enterprise: 90 minutes
  - Implement cost tracking per call: `num_chunks * cost_per_api_call`
  - Export cost metrics to billing/analytics system
  - Add "analysis credits" system: customers purchase credits, each call consumes credits based on duration
  - Provide cost estimates in UI: "This 90-minute call will use 15 analysis credits"
- **Contingency:** Implement sampling strategy (analyze only every Nth minute) if costs become prohibitive

**Risk 4: Incorrect Token Estimation Leading to API Errors**

- **Impact:** Failed analysis requests, wasted API calls, jobs stuck in `ANALYZING` state
- **Likelihood:** Low-Medium (depends on tokenizer accuracy and transcript variability)
- **Mitigation:**
  - Use the exact same tokenizer as the AI model (coordinate with AI team)
  - Set conservative chunk size limit: 6,500 tokens instead of 8,000 (19% safety margin)
  - Implement fallback: if API returns "token limit exceeded" error, split failed chunk in half and retry
  - Log all token estimation mismatches for analysis and model improvement
  - Test with diverse transcript samples (technical jargon, multilingual, heavy punctuation)
- **Contingency:** Implement dynamic chunk sizing that adapts based on error feedback

**Risk 5: Data Privacy & Compliance Violations**

- **Impact:** Regulatory penalties, customer trust loss, legal liability
- **Likelihood:** Low (if proper safeguards implemented), but high severity
- **Mitigation:**
  - Encrypt all data in transit (TLS) and at rest (encryption-at-rest for DB and object storage)
  - Implement strict access control: users can only access their own account's calls
  - Add audit logging: who accessed which call_id and when
  - Coordinate with legal/compliance team on data retention policies:
    - Default: 90 days for transcripts, 1 year for analysis summaries
    - Support customer-initiated deletion requests (GDPR compliance)
  - Evaluate PII redaction pipeline:
    - Detect and mask phone numbers, emails, credit card numbers before sending to AI API
    - Use NER (Named Entity Recognition) model to identify sensitive information
- **Contingency:** Implement data residency controls if operating in regulated markets (EU, healthcare)

#### 4.2 Key Assumptions

These assumptions should be validated with stakeholders before implementation:

1. **Audio files are pre-uploaded and accessible:**
   - Upstream services reliably upload audio to object storage
   - `audio_uri` in events is always valid and accessible (signed URL or internal path)
   - Audio format is compatible with transcription vendor (MP3, WAV, etc.)

2. **Message broker infrastructure exists:**
   - Kafka or RabbitMQ is already deployed and managed by platform team
   - We can provision new topics/queues without extensive approval
   - Broker has sufficient capacity for additional throughput

3. **AI Analysis API contract is stable:**
   - `POST /api/v1/analyze` endpoint exists with documented request/response schemas
   - API supports structured JSON output (sentiment, topics, action items)
   - 8,000-token limit is firm and enforced by the service
   - API team provides client library or OpenAPI spec

4. **Authentication is standardized:**
   - JWT or OAuth2 tokens are issued by existing auth service
   - API gateway validates tokens and injects user context
   - Authorization can be implemented by checking user_id/account_id relationships

5. **No real-time requirements:**
   - Users expect asynchronous processing (analysis takes minutes, not seconds)
   - Polling the status API or receiving event notifications is acceptable UX
   - No need for WebSocket streaming of partial results in v1

6. **Transcription accuracy is acceptable:**
   - Vendor-provided transcripts are accurate enough for AI analysis
   - No manual review or correction workflow needed in v1
   - Language detection is handled by transcription vendor

#### 4.3 External Dependencies

Success of this project depends on coordination with other teams:

**AI Team:**
- **Needed from them:**
  - Detailed API specification for `POST /api/v1/analyze`
  - Tokenization guidance: which tokenizer to use, how to count tokens accurately
  - Expected latency and throughput (e.g., p50, p95, p99 response times)
  - Rate limits per service account
  - Error code taxonomy and retry guidance
  - Support for analysis modes: "chunk analysis" vs. "summary synthesis" (if applicable)
- **Impact if delayed:** Cannot implement or test analysis integration; critical blocker
- **Mitigation:** Schedule kickoff meeting to align on contract before sprint starts

**Platform / DevOps Team:**
- **Needed from them:**
  - Provisioned Kafka topics with appropriate partitioning and retention
  - PostgreSQL database with sufficient storage and IOPS
  - Object storage buckets with lifecycle policies
  - CI/CD pipeline templates and secrets management
  - Monitoring infrastructure (Prometheus, Grafana) access
- **Impact if delayed:** Cannot deploy or operate service; blocks all testing
- **Mitigation:** Submit infrastructure requests early; use local dev environment initially

**Transcription Vendor (Third-Party):**
- **Needed from them:**
  - API credentials and sandbox environment for testing
  - Documentation: API endpoints, authentication, error codes
  - Webhook setup (if using async pattern) or polling guidance
  - SLA commitments and status page URL
- **Impact if delayed:** Cannot implement or test transcription integration
- **Mitigation:** Complete vendor evaluation and onboarding in parallel with early epics

**Product & Frontend Team:**
- **Needed from them:**
  - UX decisions: How to display in-progress vs. completed analysis
  - Which analysis fields to surface in UI (all topics? only top 5?)
  - Error message copy for user-facing failures
  - Whether to support partial results or always wait for completion
- **Impact if delayed:** May build wrong API contract or data model
- **Mitigation:** Review API design and response schemas with PM/frontend before implementation

---

### 5. Clarifying Questions

Before starting implementation, these questions need answers from stakeholders to ensure alignment and avoid rework:

#### Questions for Product Manager:

**Q1: What is the target SLA for analysis completion?**
- For a typical 30-minute call, how long can users wait before they see results?
  - < 5 minutes? (aggressive, requires optimization)
  - < 10 minutes? (reasonable with sequential processing)
  - < 30 minutes? (conservative, allows for retries and queue delays)
- Should we prioritize speed or cost optimization?

**Q2: Should we surface partial results during processing?**
- Option A: Show transcript immediately after transcription completes, before analysis finishes
- Option B: Only show results once full analysis is complete
- Option C: Show real-time progress (e.g., "Analyzing segment 3 of 8")
- Recommendation: Option A balances transparency with complexity

**Q3: How should we handle very long calls (90+ minutes)?**
- Are there subscription tier limits on call duration?
- Should we truncate analysis (e.g., analyze first 60 minutes only)?
- Should we estimate and display "analysis credits" cost before processing?

**Q4: What level of detail should sentiment-over-time provide?**
- One data point per chunk (every ~10 minutes)?
- More granular (every 2-3 minutes, requiring smaller chunks)?
- Or just overall sentiment with no time series?

#### Questions for AI Team:

**Q5: What is the exact API contract for `/api/v1/analyze`?**
- Request schema: required vs. optional fields, supported metadata
- Response schema: guaranteed fields, optional fields, nested structures
- Does the model support different "modes" (chunk analysis vs. summarization)?
- Are there specific prompt engineering guidelines we should follow?

**Q6: How should we handle token counting?**
- Which tokenizer should we use client-side? (e.g., `tiktoken`, model-specific tokenizer)
- Does the 8,000-token limit include system prompts and formatting overhead?
- What's the safe upper bound we should target per request? (e.g., 7,000 tokens)

**Q7: What are the expected latency and rate limits?**
- Average response time for a 6,500-token request?
- Rate limits: requests per second/minute per service account?
- What's the error rate SLA, and how should we handle retries?

**Q8: Can the model identify action items reliably?**
- What accuracy can we expect for action item extraction?
- Should we plan for a human review workflow in future iterations?
- Are there specific action item formats we should standardize on?

#### Questions for Frontend Team:

**Q9: How should we display errors to users?**
- For transcription failures: "Audio quality too low" or generic "Transcription failed"?
- For analysis failures: Technical details or simple "Analysis unavailable, please retry"?
- Should UI offer a manual "Retry Analysis" button, or rely on automatic retries?

**Q10: What analysis fields are most important to surface first?**
- Priority 1 fields (must show): Overall sentiment? Top topics? Action items?
- Priority 2 fields (nice to have): Sentiment over time? Topic mentions count? Raw transcript?
- Priority 3 fields (future): Per-speaker sentiment? Transcript search?

**Q11: How should we handle calls with no clear action items?**
- Show empty action items list, or display message "No action items identified"?
- Should we prompt users to manually add action items?

#### Questions for Compliance/Legal Team:

**Q12: What are the data retention requirements?**
- How long must we keep transcripts? Analysis results?
- Are there different retention periods by customer type (enterprise vs. free tier)?
- What's the process for customer-initiated deletion requests (GDPR Article 17)?

**Q13: Do we need PII redaction before sending transcripts to AI?**
- Should we automatically detect and mask phone numbers, emails, SSNs, credit cards?
- Are there specific regulations we must comply with (GDPR, HIPAA, PCI-DSS)?
- Does this apply to all customers or only specific industries?

**Q14: What are the data residency requirements?**
- Can transcripts and analysis be stored in any region, or must they stay in specific geographies?
- Are there restrictions on sending data to third-party AI APIs?

#### Questions for DevOps/Infrastructure Team:

**Q15: What monitoring and alerting should we implement?**
- What are the critical alerts (paging on-call)?
  - All jobs failing?
  - Queue backlog > threshold?
  - AI API error rate > X%?
- What are warning alerts (Slack notifications)?
- Should we set up a separate Grafana dashboard or use existing templates?

**Q16: What's the disaster recovery plan?**
- How do we recover if the database is corrupted?
- Should we implement backup job state to a secondary datastore?
- What's the RTO (Recovery Time Objective) for this service?

---
