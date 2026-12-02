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
#   sample = sample number, increasing over time
# Variables: after_only (1 = check only post-run convergence, used while
# waiting for the cluster to settle), nodes (node count), lag_during, lag_after (max entries a replica
# may trail the most advanced replica of the same partition).
# Prints one "node N: FAILED (...)" line per violation; prints nothing when
# every replica kept up.
{
  ph = $1; s = $2; n = $3; p = $4; a = $5 + 0
  key = ph SUBSEP s
  if (!(key in seen)) { seen[key] = 1; order[++ns] = key; sph[ns] = ph; snum[ns] = s }
  v[key, n, p] = a; has[key, n, p] = 1
  reported[key, n] = 1
  parts[p] = 1
  if (!((key, p) in mx) || a > mx[key, p]) mx[key, p] = a
  sum[key, n] += a
}
END {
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
        lag = mx[key, p] - v[key, n, p]
        if (lag > bound) printf "node %d: FAILED (partition %s replica %d entries behind (bound %d) in %s sample %s)\n", n, p, lag, bound, ph, snum[i]
      }
    }
  }
  if (after_only) exit
  if (have_during < 2) print "cluster: FAILED (fewer than 2 Raft progress samples inside the load window; cannot prove progress)"
  if (have_after < 1) print "cluster: FAILED (no post-run Raft progress sample)"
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
