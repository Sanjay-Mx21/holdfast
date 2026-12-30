-- name: LockPhone :exec
-- Serialises OTP requests for one phone within the caller's transaction, so
-- the rate limit cannot be raced.
SELECT pg_advisory_xact_lock(sqlc.arg(key)::bigint);

-- name: RecentChallenges :one
-- How many codes the phone was sent since a time, and when the first and
-- the last of them were (the epoch when none).
SELECT count(*)::int AS sent,
       coalesce(min(created_at), 'epoch'::timestamptz)::timestamptz AS oldest,
       coalesce(max(created_at), 'epoch'::timestamptz)::timestamptz AS latest
FROM auth.otp_challenges
WHERE phone_hmac = sqlc.arg(phone_hmac) AND created_at > sqlc.arg(since);

-- name: InsertChallenge :exec
INSERT INTO auth.otp_challenges (id, phone_hmac, code_hash, expires_at)
VALUES ($1, $2, $3, $4);

-- name: TakeAttempt :one
-- Counts one guess against the challenge the client holds (the challenge
-- cookie auth-svc set when it sent the code), in one statement: concurrent
-- guesses each take an attempt, and none is allowed past the limit. Only
-- the client that asked for the code can spend its attempts, so someone who
-- knows the phone number cannot lock its owner out (task 6.3, P68). No row:
-- no such open challenge for the phone, or no attempts left.
UPDATE auth.otp_challenges SET attempts = attempts + 1
WHERE id = sqlc.arg(id) AND phone_hmac = sqlc.arg(phone_hmac)
  AND attempts < sqlc.arg(max_attempts)::smallint AND consumed_at IS NULL AND expires_at > now()
RETURNING id, code_hash, attempts;

-- name: ConsumeChallenge :execrows
-- A correct code is used once.
UPDATE auth.otp_challenges SET consumed_at = now()
WHERE id = $1 AND consumed_at IS NULL;
