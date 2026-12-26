-- name: SetRLSSessionConfig :exec
SELECT set_config('app.account_id', sqlc.arg(account_id)::text, false),
       set_config('app.tenant_mode', sqlc.arg(tenant_mode)::text, false);
