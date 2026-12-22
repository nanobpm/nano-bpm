// Query-key prefixes shared by the definition views (live invalidation keys).
/** The paged processes list. */
export const PROCESSES_QUERY_KEY = "process-definitions";
/** The versions of one process. */
export const VERSIONS_QUERY_KEY = "process-definition-versions";
/** The resolved identity (key) of one selected process version. Deliberately
 *  NOT a live-invalidation key: a version's identity never changes while it
 *  exists, so only a deletion invalidates it (`DELETION_REFRESH_KEYS`). Under a
 *  live key, every read-model notification would re-walk the version pages. */
export const SELECTED_VERSION_QUERY_KEY = "process-definition-selected-version";
/** Every instance-list page. */
export const INSTANCES_QUERY_KEY = "instances";
/** One instance's summary (the detail pane and the pinned row). */
export const INSTANCE_QUERY_KEY = "instance";
/** One instance's execution trace. */
export const TRACE_QUERY_KEY = "trace";
/** One instance's call-activity parent chain. */
export const ANCESTOR_CHAIN_QUERY_KEY = "ancestor-chain";
/** One definition's BPMN XML (cached forever: a definition key's XML never
 *  changes while it exists, so only a deletion invalidates it). */
export const PROCESS_XML_QUERY_KEY = "process-xml";
