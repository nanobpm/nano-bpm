// The completeness notice for an instance list that included the history
// archive (#1783, #2675). Pure, so it is unit-tested without a DOM.
//
// The rule: a page is presented as complete only when the server says
// `complete: true`. A truncated, unavailable or degraded archive read always
// yields a warning that says what was not covered.
import type { ArchiveCompleteness } from "./gen";

export type ArchiveNotice = {
  /** `ok` only for a complete archive read; otherwise `warn`. */
  tone: "ok" | "warn" | "pending";
  /** One-line headline. */
  title: string;
  /** What was (and was not) covered, one line each. */
  details: string[];
};

const TRUNCATED_BY: Record<string, string> = {
  segments: "the segment budget",
  bytes: "the byte budget",
  records: "the record budget",
  timeout: "the time budget",
  manifest: "the manifest budget",
  busy: "too many archive reads in flight (nothing was read)",
};

function range(from: string | null, to: string | null): string {
  if (from == null && to == null) return "no archive time covered";
  return `${from ?? "?"} – ${to ?? "?"}`;
}

/**
 * Describe what the archive part of an `include=archive` query covered.
 * `requested` is whether the query asked for the archive: `null` only when it
 * did not. When it did but the page carries no `archive` field (a source that
 * drops `include`, or a server too old to know it), the result fails closed to
 * a warning that the list is hot-only — never silence under an active toggle.
 */
export function archiveNotice(
  requested: boolean,
  archive: ArchiveCompleteness | undefined,
  stale = false,
): ArchiveNotice | null {
  if (!requested) return null;
  // `stale`: the page on screen is a previous query's placeholder while the
  // current one loads. Its archive metadata describes another query, so no
  // coverage claim (complete or hot-only) is made for it.
  if (stale) {
    return {
      tone: "pending",
      title: "Loading archive coverage for the current filters…",
      details: ["Showing previous results until the new page arrives."],
    };
  }
  if (archive == null) {
    return {
      tone: "warn",
      title: "Archive not reported by this source: results are hot-only.",
      details: [
        "The archive was requested, but the response did not say what it covered.",
      ],
    };
  }
  const details: string[] = [];
  if (!archive.available) {
    details.push(
      `Archive not available${archive.reason ? `: ${archive.reason}` : ""}.`,
    );
  } else if (archive.reason) {
    // The server also explains an available-but-incomplete read (retention
    // moved instances mid-read, inconclusive deletion checks): show it.
    details.push(`Archive read caveat: ${archive.reason}.`);
  }
  if (archive.truncated) {
    const by = archive.truncatedBy
      ? (TRUNCATED_BY[archive.truncatedBy] ?? archive.truncatedBy)
      : "a read budget";
    details.push(`Archive read stopped early by ${by}.`);
  }
  for (const p of archive.partitions) {
    details.push(
      `Partition ${p.partition}: ${p.segmentsScanned} of ${p.segmentsTotal} segment(s) read (${range(p.from, p.to)}).`,
    );
  }
  for (const u of archive.unavailable) {
    details.push(`Could not read ${u.file}: ${u.reason}.`);
  }
  if (archive.corruptRecords > 0) {
    details.push(
      `${archive.corruptRecords} archived record(s) skipped as corrupt or of an unknown format.`,
    );
  }
  // Fail closed: anything short of an explicit, consistent "complete" warns.
  const complete =
    archive.complete &&
    archive.available &&
    !archive.reason &&
    !archive.truncated &&
    archive.unavailable.length === 0 &&
    archive.corruptRecords === 0 &&
    archive.partitions.every((p) => p.segmentsScanned >= p.segmentsTotal);
  return complete
    ? { tone: "ok", title: "Archive included: complete.", details }
    : {
        tone: "warn",
        title: "Archive included: results may be incomplete.",
        details,
      };
}
