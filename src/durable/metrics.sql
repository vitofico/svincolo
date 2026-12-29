SELECT upstream,
 count(*) FILTER(WHERE state='queued'),
 count(*) FILTER(WHERE state='running'),
 count(*) FILTER(WHERE state='expired'),
 count(*) FILTER(WHERE state='uncertain'),
 count(*) FILTER(WHERE state='completed'),
 count(*) FILTER(WHERE state='failed'),
 coalesce(avg(extract(epoch from started-created)),0)::float8,
 coalesce(max(extract(epoch from now()-created)) FILTER(WHERE state='queued'),0)::float8,
 coalesce(greatest(extract(epoch from resume_at-now()),0),0)::float8,
 capacity
FROM sv_jobs LEFT JOIN sv_limits USING(upstream) GROUP BY upstream,resume_at,capacity
