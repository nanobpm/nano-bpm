# `activateJobs` no longer returns `jobs[].leaseToken` (#3230)

The deprecated pre-8.10 alias `leaseToken` on each activated job (#1283) has
been removed. Activated jobs carry the lease token only as `jobLeaseToken`, as
in Camunda 8.10. Upgrade workers (including `c8ctl-plugin-nano`) to a release
that reads `jobLeaseToken` before upgrading the gateway. The legacy `leaseToken`
request field on job commands is still accepted.
