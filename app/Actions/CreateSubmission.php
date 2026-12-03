<?php

namespace App\Actions;

use App\Models\Submission;

/**
 * Stores a submission exactly once per idempotency key.
 *
 * Happy path is a single round-trip:
 *
 *   INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING *
 *
 * - New key       -> the row comes back from RETURNING; we created it.
 * - Existing key  -> RETURNING is empty; we fetch and return the stored row.
 * - Two requests with the same key at the same moment -> Postgres makes the
 *   second INSERT wait for the first transaction, then it hits the conflict and
 *   returns nothing; the follow-up SELECT sees the committed row. No 500s,
 *   no duplicate rows, no application-level locking.
 *
 * Why not firstOrCreate()? It does SELECT-then-INSERT, which races.
 * Why not createOrFirst()? It's race-safe, but relies on a failing INSERT +
 * catching the unique violation, which writes an error to the Postgres log
 * and leaves a dead tuple on every duplicate.
 *
 * Note: both approaches consume a sequence value per duplicate (nextval() runs
 * before the conflict check), so ids have gaps. That's expected and harmless.
 */
class CreateSubmission
{
    public function handle(array $attributes): Submission
    {
        $now = now();

        $rows = Submission::query()->insertOrIgnoreReturning(
            [
                'form_id' => $attributes['form_id'],
                'idempotency_key' => $attributes['idempotency_key'],
                'email' => $attributes['email'],
                'data' => isset($attributes['data']) ? json_encode($attributes['data']) : null,
                'created_at' => $now,
                'updated_at' => $now,
            ],
            returning: ['*'],
            uniqueBy: 'idempotency_key',
        );

        if ($rows->isNotEmpty()) {
            $submission = Submission::hydrate($rows->all())->first();
            $submission->wasRecentlyCreated = true;

            return $submission;
        }

        // Duplicate: return the original, untouched. (We deliberately don't
        // compare payloads — the spec says "return the existing one".)
        return Submission::query()
            ->where('idempotency_key', $attributes['idempotency_key'])
            ->firstOrFail();
    }
}
