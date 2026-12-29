# Cost of a complete read model on every voter

`NANOBPMN_READ_MODEL_REPLICAS=voters` (https://github.com/nanobpm/nano-bpm/issues/4603) against the default, `owner`.
Measured on 2026-12-28 with `scripts/voter-read-model-cost.mjs`.

## Conditions

- Three server processes with RF=3 and three partitions, **all on one machine with 2 CPU cores** and one disk. A
  `deploy-fast` build (optimized).
- Each instance has one service task, and is created, worked on and completed over REST. Each run takes 40 seconds.
- The machine was shared: another test run was active, and the load average was between 5 and 16. Read the numbers
  as a direction, not as capacity. **Measure again on three separate machines before changing the default.**
- **These runs used an earlier version of the script**, whose search probes created instances of their own, without
  variables and on top of the asked rate: 12 to 18 per `owner` run and 90 to 103 per `voters` run at the asked rate.
  The probes now sample the load's own creates. The numbers were not measured again since.

## Same work: 40 creates per second asked, 2 runs each

| | `owner` | `voters` | Change |
|---|---|---|---|
| CPU per instance, all nodes | 23.7 and 28.7 ms | 32.6 and 31.3 ms | about +22% |
| Disk writes per instance, all nodes | 1119 and 1026 KiB | 2049 and 1901 KiB | about +84% |
| Search delay, median | 13 and 23 ms | 77 and 75 ms | about 4 times |
| Search delay, 99th percentile | 21 and 40 ms | 285 and 518 ms | too few `owner` samples to compare |
| Probes not found within 3 s on the asked node | 13 of 18, 12 of 16 | 0 of 103, 0 of 90 | |

The second `owner` run refused 415 creates and reached 29 per second, so its numbers per instance are less certain.

## As fast as it goes: 16 clients, 3 runs each

| | `owner` | `voters` | Change |
|---|---|---|---|
| Instances per second | 63, 37, 72 (mean 57) | 36, 50, 48 (mean 45) | about -22%; the ranges overlap |
| CPU per instance, all nodes | 16.7, 22.3, 13.4 ms | 28.1, 26.9, 28.2 ms | about +58% |
| Disk writes per instance, all nodes | 595, 667, 580 KiB | 1544, 1637, 1579 KiB | about 2.6 times |
| Search delay, median | 28, 86, 53 ms (2 samples each) | 105, 91, 135 ms | |

## What it means

- Disk writes grow most. Three nodes write each row instead of one.
- Searches take longer to show a new instance. A probable reason, not measured separately: with `voters`, a node first
  proves that its store has caught up with the partition's leader. With `owner`, most probes on the asked node found
  nothing at all, because another node owned the instance.
- The delay is the time from the answer to a create until a search through the same node finds the instance.

## Run it

```bash
cd server && cargo build --profile deploy-fast -p nanobpm-gateway-rest-server && cd ..
node scripts/voter-read-model-cost.mjs --bin <server binary> --dir <directory on a real disk> --rate 40
node scripts/voter-read-model-cost.mjs --bin <server binary> --dir <directory on a real disk> --rounds 3
```

`--dir` matters: the default is the temporary directory, which is often in memory, and then the disk numbers are wrong.
