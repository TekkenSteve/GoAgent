-- name: InsertUserMessage :exec
INSERT INTO agentos_messages (
    message_id, thread_id, account_id, run_id, process_id, role, content, status,
    attachments, metadata, created_at, completed_at
) VALUES ($1, $2, $3, $4, $5, 'user', $6, 'completed', $7, $8, $9, $9);

-- name: LookupMessageOwner :one
SELECT run_id, thread_id, status
FROM agentos_messages
WHERE message_id = $1;

-- name: InsertStreamingMessage :execrows
INSERT INTO agentos_messages (
    message_id, thread_id, account_id, run_id, process_id, role, status, metadata, created_at
) VALUES ($1, $2, $3, $4, $5, $6, 'streaming', $7, $8)
ON CONFLICT (message_id) DO NOTHING;

-- name: AppendMessageContent :execrows
UPDATE agentos_messages
SET content = content || $2
WHERE message_id = $1 AND run_id = $3 AND status = 'streaming';

-- name: CompleteMessageWithContent :execrows
UPDATE agentos_messages
SET content = $2, status = 'completed', completed_at = $3
WHERE message_id = $1 AND run_id = $4 AND status = 'streaming';

-- name: CompleteMessage :execrows
UPDATE agentos_messages
SET status = 'completed', completed_at = $2
WHERE message_id = $1 AND run_id = $3 AND status = 'streaming';

-- name: CompleteReplayedMessageWithContent :exec
UPDATE agentos_messages
SET content = $2, status = 'completed', completed_at = $3
WHERE message_id = $1 AND status = 'streaming';

-- name: CompleteReplayedMessage :exec
UPDATE agentos_messages
SET status = 'completed', completed_at = $2
WHERE message_id = $1 AND status = 'streaming';

-- name: HasCompletedAssistantMessage :one
SELECT EXISTS(
    SELECT 1
    FROM agentos_messages
    WHERE run_id = $1 AND role = 'assistant' AND status = 'completed'
)::boolean;

-- name: ListMessagesByThread :many
SELECT message_id, thread_id, run_id, process_id, role, content, status,
       attachments, metadata, created_at, completed_at
FROM agentos_messages
WHERE thread_id = $1
ORDER BY created_at ASC, message_id ASC;
