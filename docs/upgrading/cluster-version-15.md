# Cluster version 15: fan-out teardown continuations (#3049)

The release that ships #3049 bumps the supported cluster version to **15**
(`CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS`, capability
`fanout-teardown-continuations-v1`). When an interrupting signal reaches a
recipient with call-activity descendants, upgraded members split the teardown
into chunked-cancel continuations instead of tearing the descendants down
inline. The leader marks such entries only once every member advertises the
capability, and does not replicate a marked entry to a member without it. A
marked entry carries cluster version 15. After the first one commits, a
previous-release binary refuses to start on that log instead of journaling
different events. Roll the whole cluster forward.
