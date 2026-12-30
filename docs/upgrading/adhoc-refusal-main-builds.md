# Clusters on an unreleased `main` build: upgrade all members together (#4927)

**Who is affected**

Only a replicated cluster with a member on a build from `main` that contains
https://github.com/nanobpm/nano-bpm/pull/4803 but not
https://github.com/nanobpm/nano-bpm/pull/4912. These are the builds from commit
https://github.com/nanobpm/nano-bpm/commit/fbfe6912d6fa9c6b5695b18f2582d3b4ffbf93c6
up to, but not including,
https://github.com/nanobpm/nano-bpm/commit/36899c28ae3fb9c634ced239764df592d92535ac.

No release is affected: v0.30.1 contains neither change and v0.31.0 contains
both. A rolling upgrade from v0.30.1 to v0.31.0 is fine, and so is a single node
without replication.

**What to do**

Do not run such a build together with v0.31.0 or any other build that contains
the second change. Bring all members to the same build in one step:

1. Stop client traffic and let every follower catch up with its leader.
2. Stop all members.
3. Install the same build, v0.31.0 or later, on all of them.
4. Start them again.

**Why**

The second change fixes a nested ad-hoc sub-process that cancelled its remaining
instances and whose result the outer one refused. It writes different events for
that completion, under the existing capability `adhoc-completion-wait-v1`. A
partition activates that capability by itself, once and for good, when every
member supports it, and both builds do. So the capability does not keep the two
builds apart: if they run together, their replicas can record different events
for the same command and stay different.
