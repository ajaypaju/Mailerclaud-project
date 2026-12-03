<?php

namespace App\Http\Controllers;

use App\Actions\CreateSubmission;
use App\Http\Requests\StoreSubmissionRequest;
use App\Http\Resources\SubmissionResource;
use App\Models\Submission;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Resources\Json\AnonymousResourceCollection;

class SubmissionController extends Controller
{
    /**
     * POST /submissions
     *
     * 201 Created -> new submission stored
     * 200 OK      -> idempotency key already seen; the original is returned
     * 400         -> validation failed
     */
    public function store(StoreSubmissionRequest $request, CreateSubmission $createSubmission): JsonResponse
    {
        $submission = $createSubmission->handle($request->validated());
        $created = $submission->wasRecentlyCreated;

        return SubmissionResource::make($submission)
            ->response()
            ->setStatusCode($created ? 201 : 200)
            ->header('Idempotent-Replayed', $created ? 'false' : 'true');
    }

    /**
     * GET /forms/{formId}/submissions?page=N — 10 per page, newest first.
     */
    public function index(string $formId): AnonymousResourceCollection
    {
        $submissions = Submission::query()
            ->where('form_id', $formId)
            ->orderByDesc('id')
            ->paginate(10);

        return SubmissionResource::collection($submissions);
    }
}
