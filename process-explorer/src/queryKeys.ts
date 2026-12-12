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
