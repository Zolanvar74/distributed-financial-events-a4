# Test evidence index

| Stage | Primary evidence |
|---|---|
| 01 Parallel Consumer Processing | `live/01-parallel-load.log`, `snapshots/01-parallel-consumer-processing/` |
| 02 Consumer Failure and Rebalancing | `live/02-failure-load.log`, `live/02-recovery-load.log`, `snapshots/02-consumer-pod-failure-and-rebalancing/` |
| 03 Replay and Deduplication | command records `03-*`, consumer logs in the stage snapshot |
| 04 Partition Ordering | `commands/` record `04-order-db-rows`, stage snapshot |
| 05 Invalid Event and DLQ | `commands/` record `05-inspect-dlq-payloads`, stage snapshot |
| 06 Offset Restart | `commands/` record `06-reset-analytics-offsets-to-earliest`, stage snapshot |
| BONUS Broker Failure and Recovery | `live/bonus-broker-load.log`, topic ISR records, broker logs in the bonus snapshot |

`console-transcript.log` is the chronological recording of the entire CMD session. Folder names may have `-FAILED` appended if a stage did not pass.
