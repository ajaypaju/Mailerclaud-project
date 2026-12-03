<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;

/**
 * Cross-checks the k6 client-side numbers against what is actually in the
 * database — the client can only report what it was told; the DB is the truth.
 */
class LoadTestReport extends Command
{
    protected $signature = 'loadtest:report {run_id? : k6 run id (defaults to loadtest/results/latest.json)}';

    protected $description = 'Report how many load-test submissions were actually stored';

    public function handle(): int
    {
        $client = $this->clientResults();
        $runId = $this->argument('run_id') ?? ($client['run_id'] ?? null);

        if (! $runId) {
            $this->error('No run id given and loadtest/results/latest.json not found.');

            return self::FAILURE;
        }

        $stored = DB::table('submissions')
            ->where('idempotency_key', 'like', $runId.'-%')
            ->selectRaw('count(*) as rows, count(distinct idempotency_key) as keys')
            ->first();

        $sent = $client['requests_sent'] ?? null;

        $this->table(['Metric', 'Value', 'Expected'], [
            ['Requests sent', $sent ?? '?', 100000],
            ['Rows stored in DB', $stored->rows, 80000],
            ['Distinct keys in DB', $stored->keys, 80000],
            ['Created (201)', $client['created_201'] ?? '?', 80000],
            ['Duplicates rejected (200, existing returned)', $client['duplicates_returned_200'] ?? '?', 20000],
            ['Errors', $client['errors'] ?? '?', 0],
            ['Throughput (req/s)', $client['throughput_rps'] ?? '?', ''],
        ]);

        $ok = (int) $stored->rows === 80000
            && (int) $stored->keys === 80000
            && ($client['created_201'] ?? null) === 80000
            && ($client['duplicates_returned_200'] ?? null) === 20000
            && ($client['errors'] ?? null) === 0;

        $ok ? $this->info('PASS — every unique key stored exactly once, every duplicate rejected.')
            : $this->warn('Numbers differ from expected — see table above.');

        return $ok ? self::SUCCESS : self::FAILURE;
    }

    private function clientResults(): array
    {
        $path = base_path('loadtest/results/latest.json');

        return is_file($path) ? json_decode(file_get_contents($path), true) : [];
    }
}
