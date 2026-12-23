INSERT INTO sv_jobs(
 id,actor,idem,fingerprint,upstream,model,request,payload,deadline,promote,
 concurrency,actor_cap,rpm,actor_rpm,tpm,tokens
) VALUES (
 $1,$2,$3,$4,$5,$6,$7,$8,
 now()+$9::bigint*interval '1 ms',now()+$10::bigint*interval '1 ms',
 $11,$12,$13,$14,$15,$16
)
