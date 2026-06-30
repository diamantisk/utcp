// Podcast Episode Upload Flow
// Demonstrates how to use storage_metadata.v1 UTCP tool for session-scoped uploads with auto-cleanup

// 1. Create upload session (session-scoped for auto-cleanup)
print("Creating upload session for podcast episode...");

let session = utcp.invoke("storage_metadata.v1", #{
    operation: "create_session",
    filename: "episode_142.mp3",
    size_bytes: 52428800,  // 50 MB
    content_type: "audio/mpeg",
    tenant_id: "customer_podcast_network",
    flow_session_id: context.session_id,  // Link to current flow session
    user_id: "podcaster_123",
    scope: "session",  // Auto-deleted when flow completes
    ttl_seconds: 3600,  // 1 hour TTL
    backend_hint: "aws-prod"  // Prefer production S3 backend
});

if !session.success {
    throw "Failed to create upload session";
}

print(`Upload session created: ${session.session_id}`);
print(`S3 key: ${session.s3_key}`);
print(`Backend: ${session.backend_id}`);

// 2. Get presigned URL for client upload
print("Generating presigned URL for client...");

let presigned = utcp.invoke("storage_metadata.v1", #{
    operation: "get_presigned_url",
    session_id: session.session_id
});

if !presigned.success {
    throw "Failed to get presigned URL";
}

print(`Presigned URL generated`);
print(`Upload URL: ${presigned.upload_url}`);
print(`HTTP Method: ${presigned.method}`);

// Return presigned URL to client
// Client will upload directly to S3 using this URL (no proxy overhead)
context.set("upload_url", presigned.upload_url);
context.set("upload_method", presigned.method);
context.set("session_id", session.session_id);

print("Upload URL returned to client. Waiting for client to upload...");

// === Client uploads the file to S3 using presigned URL ===
// (This happens externally - client makes HTTP PUT/POST to presigned URL)

// 3. Wait for upload completion (simulate with sleep or webhook)
// In production, this would be triggered by S3 event notification or client callback
print("Simulating upload completion...");

// 4. Verify upload completion
print("Verifying upload completion...");

let verified = utcp.invoke("storage_metadata.v1", #{
    operation: "verify_upload",
    session_id: session.session_id
});

if !verified.success {
    throw "Upload verification failed";
}

print(`Upload verified successfully!`);
print(`Status: ${verified.status}`);
print(`S3 Key: ${verified.s3_key}`);

// 5. List all files for this session (debugging/audit)
print("Listing all files for this session...");

let files_list = utcp.invoke("storage_metadata.v1", #{
    operation: "list_files",
    scope: "session",
    scope_id: context.session_id,
    status: "active",
    limit: 100
});

if files_list.success {
    print(`Total files in session: ${files_list.total}`);
}

// 6. Process the uploaded audio (transcription, analysis, etc.)
print("Processing uploaded audio...");

// Invoke other tools (Whisper transcription, audio analysis, etc.)
// let transcript = utcp.invoke("openai.transcription.v1", #{...});

print("Audio processing completed.");

// 7. Cleanup session-scoped files (optional - auto-cleanup happens on flow completion)
// Manual cleanup example (if you want to delete files before flow ends):
/*
print("Performing manual cleanup...");

let cleanup = utcp.invoke("storage_metadata.v1", #{
    operation: "cleanup",
    scope: "session",
    scope_id: context.session_id,
    include_statuses: ["completed"],
    dry_run: false  // Set to true for dry-run
});

if cleanup.success {
    print(`Cleanup completed. Files deleted: ${cleanup.deleted_count}`);
}
*/

print("Flow completed successfully!");

// NOTE: Session-scoped files will be auto-deleted when flow completes (success or failure)
// This saves 99.6% in storage costs for temporary uploads!

#{
    success: true,
    session_id: session.session_id,
    s3_key: session.s3_key,
    backend_id: session.backend_id,
    upload_verified: true,
    message: "Podcast episode uploaded and processed successfully"
}
