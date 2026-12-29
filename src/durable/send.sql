-- The worker may send only after this transaction commits. A managed repair
-- or a later attempt consumes another upstream allowance but keeps the
-- original caller charge.
WITH recent AS (
 SELECT upstream,tokens FROM sv_charges WHERE at>now()-interval '1 minute'
 UNION ALL SELECT upstream,tokens FROM sv_jobs WHERE state='running' AND NOT sent
), marked AS (
 UPDATE sv_jobs j SET sent=true
 WHERE id=$1 AND worker=pg_backend_pid() AND state='running' AND (sent OR deadline>clock_timestamp())
 AND (NOT $2 OR (
   (rpm IS NULL OR rpm > (SELECT count(*) FROM recent c WHERE c.upstream=j.upstream))
   AND (tpm IS NULL OR tpm >= tokens+(SELECT coalesce(sum(c.tokens),0)
      FROM recent c WHERE c.upstream=j.upstream))
 ))
 RETURNING upstream,actor,tokens,attempts
)
INSERT INTO sv_charges(upstream,actor,tokens)
 SELECT upstream,CASE WHEN $2 OR attempts>1 THEN NULL ELSE actor END,tokens FROM marked
