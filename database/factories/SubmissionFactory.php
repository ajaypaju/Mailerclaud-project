<?php

namespace Database\Factories;

use Illuminate\Database\Eloquent\Factories\Factory;
use Illuminate\Support\Str;

/**
 * @extends Factory<\App\Models\Submission>
 */
class SubmissionFactory extends Factory
{
    public function definition(): array
    {
        return [
            'form_id' => 'contact-form',
            'idempotency_key' => (string) Str::uuid(),
            'email' => fake()->safeEmail(),
            'data' => ['name' => fake()->name(), 'message' => fake()->sentence()],
        ];
    }
}
