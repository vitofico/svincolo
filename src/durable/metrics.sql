SELECT upstream,
 count(*) FILTER(WHERE state='queued'),
 count(*) FILTER(WHERE state='running'),
 count(*) FILTER(WHERE state='expired'),
 count(*) FILTER(WHERE state='uncertain'),
 coalesce(avg(extract(epoch from started-created)),0)::float8
FROM sv_jobs GROUP BY upstream
