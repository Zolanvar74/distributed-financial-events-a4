# Assignment 4 - Automated Test Summary

- Run ID: `20261212-002910`
- Suite: `all`

| Test | Status | Result |
|---|---|---|
| 01 - Parallel Consumer Processing | **PASS** | 180/180 events acknowledged; both consumer groups assigned all 3 partitions across 2 members with LAG=0; both replicas in each group logged PROCESSED; DB counts changed (2038, 2038) -> (2218, 2218). Log-marker visibility: analytics: processed_pods=2, OFFSET_COMMITTED_log=yes, PARTITION_ASSIGNMENT_log=yes; fraud: processed_pods=2, OFFSET_COMMITTED_log=yes, PARTITION_ASSIGNMENT_log=not in captured window. |
| 02 - Consumer Pod Failure and Rebalancing | **PASS** | 300/300 events acknowledged during Pod analytics-consumer-74855c8695-84hjj failure plus 60/60 after recovery; Deployment created a replacement; surviving Pod analytics-consumer-74855c8695-zbwg6 continued processing; replacement joined and processed the recovery batch; Consumer IDs changed; DB counts (2218, 2218) -> (2578, 2578); Analytics LAG=0. |
| 03 - Repeated Event / Replay / Deduplication | **PASS** | The same event_id was published twice to Kafka at offsets 1694 and 1695; both consumer databases contain exactly one row and both logs show duplicate_skipped. |
| 04 - Partition Key and Per-Account Ordering | **PASS** | 10 events (5 per account) were persisted; each account stayed on one Kafka partition and its offsets increased in publication order. No cross-account ordering is claimed. |
| 05 - Invalid Event and Dead Letter Queue | **PASS** | Malformed event was isolated; DLQ end offsets increased by 2 (expected at least 2, one per consumer group); both groups logged SENT_TO_DLQ and reached LAG=0; DLQ payloads were inspected and contain source_topic/raw_value/error_type; business table counts remained unchanged. |
| 06 - Offset Restart and Replay Safety | **PASS** | Analytics group replayed the retained topic from earliest and returned to LAG=0 across 3 partition rows; PostgreSQL counts remained (2589, 2589); duplicate_skipped was observed. |
| BONUS - Kafka Broker Failure and Replica Recovery | **PASS** | One broker was removed while 180 events were produced; 180/180 were acknowledged; all partitions retained a leader on a surviving broker and ISR contained the two surviving replicas; end offsets advanced by at least 180; broker 3 returned and ISR recovered to 3. DB counts after load=(2769, 2769). |

**TOTAL: PASS=7 FAIL=0 SKIP=0**
