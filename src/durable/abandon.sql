-- Ends jobs that this session holds but no task executes any more.
UPDATE sv_jobs SET state='uncertain',finished=now(),payload=NULL,request=NULL
 WHERE state='running' AND worker=pg_backend_pid() AND id<>ALL($1)
 RETURNING id,actor,upstream
