<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('submissions', function (Blueprint $table) {
            $table->id();
            $table->string('form_id');

            // The database, not application code, guarantees one row per key.
            // A "check then insert" in PHP races under concurrency; a UNIQUE
            // index cannot.
            $table->string('idempotency_key')->unique();

            $table->string('email');
            $table->jsonb('data')->nullable();
            $table->timestamps();

            // Serves GET /forms/{form_id}/submissions (filter + order by id).
            $table->index(['form_id', 'id']);
        });

        // Flink reads this table's change stream. FULL makes deletes/updates
        // carry the old row, so the aggregation can retract counts correctly.
        DB::statement('ALTER TABLE submissions REPLICA IDENTITY FULL');
    }

    public function down(): void
    {
        Schema::dropIfExists('submissions');
    }
};
