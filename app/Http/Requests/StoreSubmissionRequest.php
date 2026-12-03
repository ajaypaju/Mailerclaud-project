<?php

namespace App\Http\Requests;

use Illuminate\Foundation\Http\FormRequest;

class StoreSubmissionRequest extends FormRequest
{
    public function authorize(): bool
    {
        return true;
    }

    /**
     * Failures are rendered as 400 (not Laravel's default 422) — see bootstrap/app.php.
     */
    public function rules(): array
    {
        return [
            'form_id' => ['required', 'string', 'max:255'],
            // Required: without a key we cannot deduplicate client retries.
            'idempotency_key' => ['required', 'string', 'max:255'],
            'email' => ['required', 'string', 'max:255', 'email:rfc,strict'],
            'data' => ['nullable', 'array'],
        ];
    }
}
