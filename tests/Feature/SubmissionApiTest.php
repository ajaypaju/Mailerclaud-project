<?php

namespace Tests\Feature;

use App\Models\Submission;
use Illuminate\Foundation\Testing\RefreshDatabase;
use PHPUnit\Framework\Attributes\DataProvider;
use Tests\TestCase;

class SubmissionApiTest extends TestCase
{
    use RefreshDatabase;

    private function payload(array $overrides = []): array
    {
        return array_merge([
            'form_id' => 'contact-form',
            'idempotency_key' => 'abc-123',
            'email' => 'user@example.com',
            'data' => ['name' => 'John', 'message' => 'Hello'],
        ], $overrides);
    }

    public function test_it_stores_a_valid_submission(): void
    {
        $this->postJson('/submissions', $this->payload())
            ->assertCreated()
            ->assertHeader('Idempotent-Replayed', 'false')
            ->assertJsonPath('form_id', 'contact-form')
            ->assertJsonPath('data.name', 'John');

        $this->assertDatabaseCount('submissions', 1);
    }

    public function test_a_repeated_idempotency_key_returns_the_original_without_storing_again(): void
    {
        $first = $this->postJson('/submissions', $this->payload())->assertCreated();

        // Even with a different body, the key wins: the original comes back.
        $this->postJson('/submissions', $this->payload(['email' => 'other@example.com']))
            ->assertOk()
            ->assertHeader('Idempotent-Replayed', 'true')
            ->assertJsonPath('id', $first->json('id'))
            ->assertJsonPath('email', 'user@example.com');

        $this->assertDatabaseCount('submissions', 1);
    }

    public static function invalidPayloads(): array
    {
        return [
            'missing form_id' => [['form_id' => null], 'form_id'],
            'empty form_id' => [['form_id' => ''], 'form_id'],
            'invalid email' => [['email' => 'not-an-email'], 'email'],
            'missing email' => [['email' => null], 'email'],
            'missing idempotency_key' => [['idempotency_key' => null], 'idempotency_key'],
            'data not an object' => [['data' => 'text'], 'data'],
        ];
    }

    #[DataProvider('invalidPayloads')]
    public function test_invalid_input_is_rejected_with_400(array $overrides, string $field): void
    {
        $this->postJson('/submissions', array_filter($this->payload($overrides), fn ($v) => $v !== null))
            ->assertStatus(400)
            ->assertJsonValidationErrors([$field]);

        $this->assertDatabaseCount('submissions', 0);
    }

    public function test_errors_are_json_even_without_an_accept_header(): void
    {
        $this->post('/submissions', ['form_id' => 'x'])
            ->assertStatus(400)
            ->assertJsonStructure(['message', 'errors']);
    }

    public function test_listing_is_scoped_to_the_form_and_paginated_by_10(): void
    {
        Submission::factory()->count(25)->create(['form_id' => 'contact-form']);
        Submission::factory()->count(3)->create(['form_id' => 'other-form']);

        $this->getJson('/forms/contact-form/submissions')
            ->assertOk()
            ->assertJsonCount(10, 'data')
            ->assertJsonPath('meta.total', 25)
            ->assertJsonPath('meta.per_page', 10)
            ->assertJsonPath('meta.last_page', 3);

        $this->getJson('/forms/contact-form/submissions?page=3')
            ->assertOk()
            ->assertJsonCount(5, 'data');
    }

    public function test_listing_an_unknown_form_returns_an_empty_page(): void
    {
        $this->getJson('/forms/nope/submissions')
            ->assertOk()
            ->assertJsonCount(0, 'data')
            ->assertJsonPath('meta.total', 0);
    }
}
