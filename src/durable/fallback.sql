-- $11 returns an attempt that a spending cap stopped before the send fence.
WITH waiting AS (
 SELECT count(*) AS total, count(*) FILTER(WHERE actor=$9) AS personal
 FROM sv_jobs WHERE upstream=$2 AND state='queued' AND deadline>clock_timestamp()
)
UPDATE sv_jobs SET state='queued',sent=false,ready=now(),upstream=$2,
 request=$3,concurrency=$4,rpm=$5,tpm=$6,tokens=$7,attempts=attempts-$11
WHERE id=$1 AND state='running' AND worker=pg_backend_pid() AND deadline>clock_timestamp()
 AND (SELECT total<$8 AND personal<$10 FROM waiting)
