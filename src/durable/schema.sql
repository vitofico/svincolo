-- Serialize simultaneous first boots.
BEGIN;
SELECT pg_advisory_xact_lock(861017);
CREATE TABLE IF NOT EXISTS sv_jobs (
 id text PRIMARY KEY, actor text NOT NULL, idem bytea, fingerprint bytea NOT NULL,
 upstream text NOT NULL, model text NOT NULL, request text, payload bytea,
 created timestamptz NOT NULL DEFAULT now(), deadline timestamptz NOT NULL,
 ready timestamptz NOT NULL DEFAULT now(), promote timestamptz NOT NULL,
 state text NOT NULL DEFAULT 'queued', sent boolean NOT NULL DEFAULT false, worker integer, session_start timestamptz,
 started timestamptz, finished timestamptz, attempts integer NOT NULL DEFAULT 0,
 concurrency integer NOT NULL, actor_cap integer NOT NULL,
 rpm bigint, actor_rpm bigint, tpm bigint, tokens bigint NOT NULL,
 status integer, headers text,
 UNIQUE(actor,idem)
);
CREATE INDEX IF NOT EXISTS sv_pending ON sv_jobs(upstream,actor) WHERE state IN ('queued','running');
CREATE INDEX IF NOT EXISTS sv_finished ON sv_jobs(finished);
CREATE TABLE IF NOT EXISTS sv_chunks (
 job text REFERENCES sv_jobs ON DELETE CASCADE, seq integer, data bytea NOT NULL,
 PRIMARY KEY(job,seq)
);
CREATE TABLE IF NOT EXISTS sv_charges (
 at timestamptz DEFAULT now(), upstream text, actor text, tokens bigint
);
CREATE INDEX IF NOT EXISTS sv_at ON sv_charges(at);
CREATE TABLE IF NOT EXISTS sv_limits (
 upstream text PRIMARY KEY, capacity integer NOT NULL, resume_at timestamptz NOT NULL
);
COMMIT;
