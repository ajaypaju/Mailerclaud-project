<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;

/**
 * Proves the Flink output is exact: recomputes the per-form, per-hour counts
 * straight from the submissions table and diffs them against what Flink wrote.
 * Run it after a load test, and again after killing/restarting Flink.
 */
class VerifyAggregation extends Command
{
    protected $signature = 'aggregation:verify';

    protected $description = 'Compare Flink hourly counts with counts recomputed from the submissions table';

    public function handle(): int
    {
        $mismatches = DB::select(<<<'SQL'
            WITH truth AS (
                SELECT form_id, date_trunc('hour', created_at) AS hour_start, count(*) AS cnt
                FROM submissions
                GROUP BY 1, 2
            )
            SELECT coalesce(t.form_id, f.form_id)       AS form_id,
                   coalesce(t.hour_start, f.hour_start) AS hour_start,
                   t.cnt                                AS expected,
                   f.submission_count                   AS flink
            FROM truth t
            FULL OUTER JOIN form_hourly_counts f
              ON f.form_id = t.form_id AND f.hour_start = t.hour_start
            WHERE t.cnt IS DISTINCT FROM f.submission_count
            ORDER BY 2 DESC, 1
        SQL);

        $dbTotal = DB::table('submissions')->count();
        $flinkTotal = (int) DB::table('form_hourly_counts')->sum('submission_count');
        $buckets = DB::table('form_hourly_counts')->count();

        $this->line("Submissions in DB : {$dbTotal}");
        $this->line("Sum of Flink counts: {$flinkTotal}  ({$buckets} form/hour buckets)");

        if ($mismatches === []) {
            $this->info('MATCH — Flink counts equal the source of truth (nothing lost, nothing double-counted).');

            return self::SUCCESS;
        }

        $this->warn(count($mismatches).' bucket(s) differ (if a load is still running, Flink may just be catching up):');
        $this->table(['form_id', 'hour_start', 'expected', 'flink'], array_map(
            fn ($r) => [$r->form_id, $r->hour_start, $r->expected ?? '—', $r->flink ?? '—'],
            array_slice($mismatches, 0, 20),
        ));

        return self::FAILURE;
    }
}
