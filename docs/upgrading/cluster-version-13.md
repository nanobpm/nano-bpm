# Cluster version 13: reused definition on identical redeployment (#3080)

The release that ships #3080 bumps the supported cluster version to **13**
(`CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`, capability
`deployment-reused-definition-v1`). When every process a deployment submits
is identical to its latest version, no new version is created; the
`DeploymentCreated` record now names the first reused definition, so the
deployment's audit-log entry answers `processDefinitionKey` filters. The
previous release journals the record without it.

- **While any member runs the previous release**, the leader does not mark
  entries, and every replica journals the previous release's record.
- **Once every member advertises `deployment-reused-definition-v1`**, the
  leader marks each new entry. A marked entry carries cluster version 13, and
  every replica names the reused definition.
- **Entries already in the log** keep the previous record on replay.

After the first marked entry commits, a previous-release binary refuses to
start on that log. Roll the whole cluster forward.
