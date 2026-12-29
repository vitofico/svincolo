-- Called under the same transaction lock as submission. Filter blocked
-- callers before ranking so a throttled tenant cannot stall its neighbours.
-- attempts counts dispatches. Only the first one costs the caller a request.
WITH live AS MATERIALIZED (
 SELECT upstream,actor FROM sv_jobs WHERE state='running'
), recent AS MATERIALIZED (
 SELECT upstream,actor,tokens FROM sv_charges WHERE at > statement_timestamp()-interval '1 minute'
 UNION ALL SELECT upstream,CASE WHEN attempts=1 THEN actor END,tokens
 FROM sv_jobs WHERE state='running' AND NOT sent
), candidate AS (
 SELECT j.id FROM sv_jobs j LEFT JOIN sv_limits l USING(upstream)
 WHERE state='queued' AND ready<=statement_timestamp() AND deadline>statement_timestamp()
 AND (l.resume_at IS NULL OR l.resume_at<=statement_timestamp())
 AND (SELECT count(*) FROM live r WHERE r.upstream=j.upstream)<least(concurrency,l.capacity)
 AND (SELECT count(*) FROM live r WHERE r.actor=j.actor)<actor_cap
 AND (rpm IS NULL OR (SELECT count(*) FROM recent r WHERE r.upstream=j.upstream)<rpm)
 AND (actor_rpm IS NULL OR attempts>0 OR (SELECT count(*) FROM recent r WHERE r.actor=j.actor)<actor_rpm)
 AND (tpm IS NULL OR (SELECT coalesce(sum(r.tokens),0) FROM recent r WHERE r.upstream=j.upstream)+j.tokens<=tpm)
 ORDER BY promote>statement_timestamp(), (SELECT count(*) FROM live r WHERE r.actor=j.actor AND r.upstream=j.upstream),created,id
 LIMIT 1
), claimed AS (
 UPDATE sv_jobs SET state='running', worker=pg_backend_pid(),
 session_start=(SELECT backend_start FROM pg_stat_activity WHERE pid=pg_backend_pid()),
 started=statement_timestamp(), attempts=attempts+1 WHERE id=(SELECT id FROM candidate)
 AND state='queued' AND deadline>clock_timestamp() AND ready<=clock_timestamp()
 RETURNING *
)
SELECT id,actor,model,request,payload,upstream,attempts,concurrency,
 (extract(epoch from statement_timestamp()-created)*1000)::bigint AS elapsed_ms FROM claimed
