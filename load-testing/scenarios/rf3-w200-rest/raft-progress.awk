# Per-replica Raft progress check for local-rf3.sh (#2296).
#
# HTTP readiness and positive aggregate throughput can mask a stalled replica:
# the leaders keep committing on a majority while one follower falls behind.
# This checks the scrape-computed nanobpm_raft_last_applied_index gauges
# sampled from every node instead.
#
# Input lines (whitespace-separated): <phase> <sample> <node> <partition> <applied>
#   phase  = during (sampled inside the load measurement window) | after
#            (sampled once the load stopped and the cluster settled)
#          | target (one sample taken right after the load stopped; its
#            per-partition maximum is the FIXED catch-up target every replica
#            must reach in `after` samples, instead of the moving maximum —
#            target rows must cover every node/partition replica, else the
#            run fails: a missing leader would lower the target)
#   sample = sample number, increasing over time
# A line "<phase> <sample> mark" registers a sample with no replica rows, so a
# sampling round in which every scrape failed is still checked (and fails).
# Variables: partitions (expected partition count; every id 0..partitions-1 must
# be reported by every node, even if no node ever reported it), after_only (1 = check only post-run convergence, used while
# waiting for the cluster to settle), nodes (node count), lag_during, lag_after (max entries a replica
# may trail the most advanced replica of the same partition).
# Prints one "node N: FAILED (...)" line per violation; prints nothing when
# every replica kept up.
BEGIN { for (p = 0; p < partitions + 0; p++) parts[p] = 1 }
{
  ph = $1; s = $2; n = $3; p = $4; a = $5 + 0
  if (ph == "target") {
    tseen = 1; if (n == "mark") next
    tcov[n, p] = 1; parts[p] = 1
    if (!(p in tmx) || a > tmx[p]) tmx[p] = a
    next
  }
  key = ph SUBSEP s
  if (!(key in seen)) { seen[key] = 1; order[++ns] = key; sph[ns] = ph; snum[ns] = s }
  if (n == "mark") next
  v[key, n, p] = a; has[key, n, p] = 1
  reported[key, n] = 1
  parts[p] = 1
  if (!((key, p) in mx) || a > mx[key, p]) mx[key, p] = a
  sum[key, n] += a
}
END {
  # An incomplete target sample (a scrape failed or omitted a replica) could
  # lower the target below the true leader, so it must cover every replica.
  if (tseen) for (n = 0; n < nodes; n++) for (p in parts)
    if (!((n, p) in tcov)) printf "node %d: FAILED (partition %s replica missing in target sample)\n", n, p
  if (ns == 0 && tseen) exit
  if (ns == 0) { print "cluster: FAILED (no nanobpm_raft_last_applied_index samples; binary predates #2296 or scrapes failed)"; exit }
  have_during = 0; have_after = 0
  for (i = 1; i <= ns; i++) {
    key = order[i]; ph = sph[i]
    if (ph == "during") have_during++
    if (ph == "after") have_after++
    bound = (ph == "after") ? lag_after + 0 : lag_during + 0
    for (n = 0; n < nodes; n++) {
      if (!((key, n) in reported)) { printf "node %d: FAILED (no Raft progress series in %s sample %s)\n", n, ph, snum[i]; continue }
      for (p in parts) {
        if (!((key, n, p) in has)) { printf "node %d: FAILED (partition %s replica missing in %s sample %s)\n", n, p, ph, snum[i]; continue }
        ref = (ph == "after" && (p in tmx)) ? tmx[p] : mx[key, p]
        lag = ref - v[key, n, p]
        if (lag > bound) printf "node %d: FAILED (partition %s replica %d entries behind (bound %d) in %s sample %s)\n", n, p, lag, bound, ph, snum[i]
      }
    }
  }
  if (after_only) exit
  if (have_during < 2) print "cluster: FAILED (fewer than 2 Raft progress samples inside the load window; cannot prove progress)"
  if (have_after < 1) print "cluster: FAILED (no post-run Raft progress sample)"
  # Per replica: whenever a partition's most advanced replica moved between
  # consecutive in-window samples, every replica of it must have moved too
  # (progress on other partitions must not mask one stalled replica; an idle
  # partition, whose maximum did not move, is not required to advance).
  for (n = 0; n < nodes; n++) for (p in parts) {
    prev = ""
    for (i = 1; i <= ns; i++) {
      if (sph[i] != "during") continue
      key = order[i]
      if (!((key, n, p) in has)) { prev = ""; continue }
      if (prev != "" && ((prev, p) in mx) && mx[key, p] > mx[prev, p] && v[key, n, p] <= v[prev, n, p])
        printf "node %d: FAILED (partition %s replica stalled at %d between samples %s and %s)\n", n, p, v[key, n, p], psnum, snum[i]
      prev = key; psnum = snum[i]
    }
  }
  # Every replica must keep applying while load runs: its applied total must
  # strictly grow between consecutive in-window samples.
  for (n = 0; n < nodes; n++) {
    prev = ""
    for (i = 1; i <= ns; i++) {
      if (sph[i] != "during") continue
      key = order[i]
      if (!((key, n) in reported)) { prev = ""; continue }
      if (prev != "" && sum[key, n] <= sum[prev, n])
        printf "node %d: FAILED (Raft applied index stalled at %d between samples %s and %s)\n", n, sum[key, n], psnum, snum[i]
      prev = key; psnum = snum[i]
    }
  }
}
