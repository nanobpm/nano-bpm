# Cluster version 16: synchronous message correlation authorization (#3454)

The release that ships #3454 bumps the supported cluster version to **16**
(`CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ`, capability
`message-correlation-authz-v1`). `POST /messages/correlation` is authorized
against the process it matches, not as a publication. The leader replicates
such a correlation only once every member advertises the capability, and the
entry carries cluster version 16. After the first one commits, a
previous-release binary refuses to start on that log instead of replaying it
under the publication permission. Roll the whole cluster forward.
