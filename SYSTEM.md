# Submission API: How the System Works

This service accepts form submissions over HTTP and stores each one exactly once, even when a client retries the same request. A streaming job then keeps live counts of submissions per form, per hour. The counts stay exact if the streaming job crashes and restarts.

The system has three parts:

1. **A Laravel API** (PHP 8.4, Laravel 13, nginx + php-fpm) that writes and reads submissions.
2. **PostgreSQL 16**, which stores every submission and is the source of truth.
3. **An Apache Flink 1.20 SQL job** that reads Postgres's change stream and writes hourly counts back to Postgres.

```
                 POST /submissions                       GET /forms/{id}/submissions
   client ───────────────────────────► Laravel API ◄────────────────────────── client
                                           │   ▲
                 INSERT … ON CONFLICT      │   │  SELECT
                                           ▼   │
                                ┌───────────────────────┐
                                │      PostgreSQL       │
                                │  submissions          │──── WAL (logical replication, CDC) ───┐
                                │  form_hourly_counts   │◄─── JDBC upsert ─────────────┐        │
                                └───────────────────────┘                              │        ▼
                                                                                ┌──────────────────┐
                                                                                │   Flink SQL job  │
                                                                                │ GROUP BY form,   │
                                                                                │ hour(created_at) │
                                                                                └──────────────────┘
```

The API never computes the hourly counts. Flink writes them to `form_hourly_counts`.

---

## 1. Data model

Both tables are defined in [database/migrations/](database/migrations/).

### `submissions` (source of truth)

| Column            | Type        | Notes                                                  |
|-------------------|-------------|--------------------------------------------------------|
| `id`              | bigserial   | Primary key                                            |
| `form_id`         | varchar     |                                                        |
| `idempotency_key` | varchar     | **UNIQUE**: the database guarantees one row per key    |
| `email`           | varchar     |                                                        |
| `data`            | jsonb       | Optional, free-form object                             |
| `created_at`      | timestamp   | Also used by Flink as the event time                   |
| `updated_at`      | timestamp   |                                                        |

- The index on `(form_id, id)` serves the paginated listing endpoint.
- `REPLICA IDENTITY FULL` is set on this table. It makes updates and deletes in the change stream carry the full old row, so Flink can subtract the old row from the right bucket.

### `form_hourly_counts` (written only by Flink)

| Column             | Type      |
|--------------------|-----------|
| `form_id`          | varchar   |
| `hour_start`       | timestamp |
| `submission_count` | bigint    |

The primary key is `(form_id, hour_start)`. Flink upserts the **absolute** count for each key, never an increment. If Flink replays events after a crash, it overwrites a row with the same value instead of adding to it.

---

## 2. The API

Routes are in [routes/api.php](routes/api.php). There is no `/api` prefix because the spec asks for `/submissions`. [bootstrap/app.php](bootstrap/app.php) sets `apiPrefix: ''`.

| Method | Path                               | Purpose                                              |
|--------|------------------------------------|------------------------------------------------------|
| POST   | `/submissions`                     | Store a submission (idempotent)                      |
| GET    | `/forms/{formId}/submissions`      | List a form's submissions, 10 per page, newest first |

### POST /submissions

Request body:

```json
{
  "form_id": "contact-form",
  "idempotency_key": "abc-123",
  "email": "user@example.com",
  "data": { "name": "John", "message": "Hello" }
}
```

Validation rules ([StoreSubmissionRequest.php](app/Http/Requests/StoreSubmissionRequest.php)):

- `form_id`: required string, at most 255 characters.
- `idempotency_key`: required string, at most 255 characters. Without a key, retries cannot be deduplicated.
- `email`: required, must be a valid RFC address.
- `data`: optional, must be an object.

Responses:

| Status | Meaning                                                   | `Idempotent-Replayed` header |
|--------|-----------------------------------------------------------|------------------------------|
| 201    | New submission stored                                     | `false`                      |
| 200    | The key was already used; the original row is returned    | `true`                       |
| 400    | Validation failed (`{ message, errors }`)                 | n/a                          |

Two details apply to every response:

- Laravel returns 422 for validation errors by default. [bootstrap/app.php](bootstrap/app.php) changes this to 400, as the spec requires.
- [ForceJsonResponse](app/Http/Middleware/ForceJsonResponse.php) makes every API response JSON, even when the client sends no `Accept` header.

### How idempotency works

The logic is in [CreateSubmission.php](app/Actions/CreateSubmission.php). The common case costs one database round trip:

```sql
INSERT INTO submissions (...) VALUES (...)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;
```

- **New key:** `RETURNING` gives back the new row, and the API responds 201.
- **Key already used:** `RETURNING` is empty. The API selects the existing row and responds 200 with it, unchanged. A retry with a different body still returns the original. The API does not compare payloads.
- **Two requests with the same key at the same moment:** Postgres makes the second `INSERT` wait until the first transaction commits. The second insert then hits the conflict, and the follow-up `SELECT` finds the committed row. This produces no duplicate rows, no 500 errors and no locking in the application.

Why the code doesn't use the usual Laravel helpers:

- `firstOrCreate()` runs a `SELECT` and then an `INSERT`, so two concurrent requests can both pass the `SELECT` and race.
- `createOrFirst()` is safe under concurrency, but it relies on a failing `INSERT`. Every duplicate then writes an error to the Postgres log and leaves a dead tuple.

IDs have gaps. Postgres assigns the next id before it checks for a conflict, so every rejected duplicate still uses up an id. After 120,000 requests with 96,000 stored rows, the next id is 120,001. This is expected and harmless: the id is a row identifier, not a count.

---

## 3. The streaming aggregation (Flink)

The job is defined in [flink/sql/hourly_counts.sql](flink/sql/hourly_counts.sql) and runs on the Flink cluster from [docker-compose.yml](docker-compose.yml).

### Pipeline

```
Postgres WAL ──(postgres-cdc / Debezium)──► GROUP BY form_id, FLOOR(created_at TO HOUR) ──(JDBC upsert)──► form_hourly_counts
```

1. **Source:** `postgres-cdc` reads the `submissions` table through a logical replication slot (`flink_submissions`, `pgoutput` plugin). In `initial` startup mode, it first takes a snapshot of the existing rows and then follows the WAL.
2. **Aggregate:** a `GROUP BY` that updates continuously. This was chosen over a tumbling window because a window only emits once its hour closes, and the counts need to update live.
3. **Sink:** the JDBC connector upserts into `form_hourly_counts` by primary key, flushing every second or every 1,000 rows.
4. **Mini-batching:** Flink buffers updates for up to 1 second or 5,000 rows. Under load, this turns thousands of single-row updates to the same key into one write.

### Why the counts survive a crash exactly

Four mechanisms work together:

| Mechanism | Configured in | Effect |
|---|---|---|
| Exactly-once checkpoints every 5 s, in RocksDB (incremental) | `docker-compose.yml` | Each checkpoint saves the running counts and the WAL position (LSN) the job has reached. |
| The LSN is confirmed to Postgres only after a checkpoint completes | postgres-cdc connector | Postgres keeps any WAL that Flink might still need to replay. |
| Event-time bucketing on `created_at` | SQL job | A replayed event always lands in the same hour bucket. The bucket never depends on when Flink sees the event. |
| Upsert of absolute counts | SQL job and the primary key | Writing the same result twice is harmless. |

After a crash, Flink restores the last completed checkpoint and replays the WAL from the LSN saved in it. The restart strategy (`fixed-delay`: 1,000 attempts, 5 s apart) brings the job back automatically.

### Cluster layout

| Service       | Role                                               | Port (host) |
|---------------|----------------------------------------------------|-------------|
| `postgres`    | Postgres 16 with `wal_level=logical`               | 5434        |
| `app`         | Laravel on nginx + php-fpm (`serversideup/php`)    | 8088        |
| `jobmanager`  | Flink coordinator and web UI                       | 8081        |
| `taskmanager` | Runs the job and holds its state (2 slots)         | none        |

The JobManager and TaskManager share the `flink-checkpoints` volume. [flink/Dockerfile](flink/Dockerfile) adds the postgres-cdc connector, the JDBC connector and the Postgres driver to the stock Flink image.

The API runs on nginx + php-fpm rather than `php artisan serve`. The built-in dev server opens a new TCP connection for every request. At load-test volume, that used up the host's ephemeral ports and requests started timing out (`dial: i/o timeout`).

---

## 4. Running it locally

```bash
# 1. Install PHP dependencies (host)
composer install

# 2. Start Postgres, the API (:8088) and Flink (:8081)
docker compose up -d

# 3. Create the tables (from the host; .env points at Postgres on localhost:5434)
php artisan migrate

# 4. Start the Flink job (after the migrations have created the tables)
docker compose exec jobmanager ./bin/sql-client.sh -f /opt/flink/sql/hourly_counts.sql
```

Example requests:

```bash
curl -i -X POST localhost:8088/submissions -H 'Content-Type: application/json' \
  -d '{"form_id":"contact-form","idempotency_key":"abc-123","email":"user@example.com","data":{"name":"John"}}'

curl localhost:8088/forms/contact-form/submissions?page=1
```

To see the aggregated counts:

```bash
docker compose exec postgres psql -U app -d submissions -c "select * from form_hourly_counts order by hour_start, form_id"
```

The Flink web UI at http://localhost:8081/ shows the running job, its checkpoints and its restarts.

---

## 5. Verification

### Automated tests

[tests/Feature/SubmissionApiTest.php](tests/Feature/SubmissionApiTest.php) covers:

- storing a valid submission
- a repeated key returning the original row
- 400 responses for each kind of invalid input
- JSON errors when the client sends no `Accept` header
- pagination scoped to one form
- an empty page for an unknown form

The tests run against a **real Postgres** database named `submissions_test`, not SQLite, so that `ON CONFLICT` and `jsonb` behave as they do in production. Create it once, then run the tests:

```bash
docker compose exec postgres psql -U app -d submissions -c "CREATE DATABASE submissions_test"
php artisan test
```

Do not run the tests while the config is cached (`php artisan config:cache`). Cached config ignores `phpunit.xml`, so the tests would use the main database.

### Load test (k6)

[loadtest/submissions.js](loadtest/submissions.js) sends 100,000 `POST /submissions` requests from 50 virtual users:

- 80,000 requests use new keys.
- 20,000 requests reuse a key from the same block of 5. Each duplicate is sent a few iterations after its original, so it is often in flight at the same time and exercises the race.
- Each run gets a unique `RUN_ID`, so running the test again doesn't turn every request into a duplicate.

k6 runs inside the Compose network and calls the app container directly:

```bash
docker run --rm --network project_default -v "$PWD/loadtest:/scripts" grafana/k6:1.0.0 run \
  -e BASE_URL=http://app:8080 /scripts/submissions.js

php artisan loadtest:report            # compares k6's numbers with the rows actually in the DB
```

[`loadtest:report`](app/Console/Commands/LoadTestReport.php) passes only if all of these are true:

- the database holds exactly 80,000 rows and 80,000 distinct keys
- k6 saw 80,000 responses with status 201
- k6 saw 20,000 responses with status 200
- k6 saw 0 errors

The client's figures only show what the API told it, so the command checks them against the database. Results are written to `loadtest/results/latest.json`.

#### Results (MacBook, 10 cores, everything in Docker Desktop)

| Metric | Result |
|---|---|
| Requests sent | 100,000 |
| Submissions stored (rows in DB) | **80,000** (80,000 distinct keys) |
| Duplicates correctly rejected (200 + original returned) | **20,000** |
| Errors | **0** |
| Throughput | **554 req/s** (180.5 s total) |
| Latency p50 / p95 / p99 | 86 / 126 / 174 ms |

Each request boots Laravel on 20 php-fpm workers with code bind-mounted from macOS, and that limits throughput. Postgres was not the bottleneck. Laravel Octane, which boots the app once per worker, or a native Linux host would raise the number.

### Aggregation check

[`aggregation:verify`](app/Console/Commands/VerifyAggregation.php) recomputes the per-form, per-hour counts directly from `submissions`. It then runs a `FULL OUTER JOIN` against `form_hourly_counts` and lists every bucket where the two differ. `MATCH` means no submission was lost and none was counted twice.

```bash
php artisan aggregation:verify
```

After the 100k load test, Flink held 5 buckets of 16,000 each (80,000 total), and the result was `MATCH`.

### Crash test

To test recovery: start a load, kill the TaskManager with `SIGKILL` partway through, restart it, then verify.

```bash
docker compose kill taskmanager     # simulates the machine dying, with no graceful shutdown
docker compose start taskmanager    # Flink restores the last checkpoint and replays the WAL
php artisan aggregation:verify
```

Observed result: the TaskManager was killed during a 20,000-request run. Flink restored from `chk-49` and replayed the WAL from the LSN saved in that checkpoint. The final count was 96,000 in both the database and Flink: `MATCH`, with nothing lost and nothing double-counted.

---

## 6. Code map

| Path | What it is |
|---|---|
| [app/Http/Controllers/SubmissionController.php](app/Http/Controllers/SubmissionController.php) | Store and list endpoints |
| [app/Actions/CreateSubmission.php](app/Actions/CreateSubmission.php) | Idempotent insert |
| [app/Http/Requests/StoreSubmissionRequest.php](app/Http/Requests/StoreSubmissionRequest.php) | Validation rules |
| [app/Http/Resources/SubmissionResource.php](app/Http/Resources/SubmissionResource.php) | JSON shape of a submission |
| [app/Http/Middleware/ForceJsonResponse.php](app/Http/Middleware/ForceJsonResponse.php) | Forces JSON responses for API routes |
| [app/Console/Commands/](app/Console/Commands/) | `loadtest:report`, `aggregation:verify` |
| [bootstrap/app.php](bootstrap/app.php) | Route prefix, middleware, 400-instead-of-422 handler |
| [database/migrations/](database/migrations/) | `submissions` and `form_hourly_counts` schemas |
| [flink/](flink/) | Flink image and SQL job |
| [loadtest/](loadtest/) | k6 script and results |

---

## 7. Design decisions and limits

- **The database enforces idempotency, not PHP.** A unique index cannot race. A check-then-insert in application code can.
- **Flink reads the database's change log (CDC) instead of the app publishing events.** Without CDC, the app would need a message broker and a second write that could fail on its own.
- **A duplicate key returns the original even if the body differs.** The spec says to return the existing submission. A stricter API could reject a mismatched body with 409 or 422.
- **The counts are eventually consistent.** Mini-batching and sink flushing add about 1 to 2 seconds of delay.
- **The setup is for local development only.** Credentials are hard-coded in `docker-compose.yml` and the Flink SQL, checkpoints go to a local Docker volume, and Flink runs with parallelism 1. In production, credentials would come from secrets, checkpoints would go to durable storage such as S3, and parallelism would be raised.
