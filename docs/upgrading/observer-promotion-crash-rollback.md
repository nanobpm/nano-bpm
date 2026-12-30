# Observer: finish a crashed promotion before going back to the older release (#4775)

This applies only if an observer stopped (a crash, a kill or a power loss) during a
[manual promotion](../adr/0072-observer-nodes.md) under the new release, and you
then want to go back to the previous release.

**What happens**

A promotion keeps a staging record,
`<data_dir>/raft/observer-promotion.staging`, until it commits. The new release
also writes into it what it needs to undo the promotion
([#4622](https://github.com/nanobpm/nano-bpm/issues/4622)). The previous release
cannot read that format, so it refuses to start the observer while the record is
there. The refusal changes no data.

**What to do**

1. Before you go back, start the observer once with the **new** release and wait
   until it is up. At boot it discards the promotion that did not commit, restores
   what the promotion changed and removes the record.
2. Check that `<data_dir>/raft/observer-promotion.staging` is gone.
3. Stop the observer and start it with the previous release.

If you already started the previous release and it refused, do the same: start the new
release once, then go back.

Do not delete the record by hand. The observer would then keep the epoch of the
promotion that did not commit, and refuse a later promotion with a lower generation.

You can go back to the previous release only as long as
[no cluster-version transition has committed](../upgrading.md#downgrades-are-not-supported).
