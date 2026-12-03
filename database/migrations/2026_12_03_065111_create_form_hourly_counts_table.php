<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

/**
 * Written only by the Flink job (flink/sql/hourly_counts.sql), read by the API.
 *
 * The primary key is what makes the Flink sink idempotent: Flink upserts the
 * *absolute* count for (form_id, hour_start), so replaying after a crash
 * overwrites a row with the same value instead of adding to it.
 */
return new class extends Migration
{
    public function up(): void
    {
        Schema::create('form_hourly_counts', function (Blueprint $table) {
            $table->string('form_id');
            $table->timestamp('hour_start');
            $table->unsignedBigInteger('submission_count');
            $table->primary(['form_id', 'hour_start']);
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('form_hourly_counts');
    }
};
