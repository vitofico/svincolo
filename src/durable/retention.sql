-- Results cascade into chunks, so each statement removes a bounded batch.
DELETE FROM sv_jobs WHERE id=ANY(ARRAY(
 SELECT id FROM sv_jobs WHERE finished<now()-interval '24 hours'
 ORDER BY finished LIMIT $1 FOR UPDATE SKIP LOCKED))
