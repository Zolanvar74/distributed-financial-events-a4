# Real-Time Financial Event Processing with Kafka

This project runs a financial event pipeline on Kubernetes. A FastAPI producer publishes events to Apache Kafka. Two independent consumer groups process each event and store their results in PostgreSQL.

## Architecture

```text
                    HTTP POST /events
                             |
                      FastAPI producer
                             | key = account_id
                             v
              Kafka KRaft cluster (3 brokers)
              financial-events (3 partitions, RF=3)
                     /                    \
          analytics-group              fraud-group
          (2 consumer pods)         (2 consumer pods)
                  |                        |
           analytics_events           fraud_events
                  \________ PostgreSQL ___/

       Both consumer groups send failed events to financial-events-dlq.
```

- The producer publishes to `financial-events` with `account_id` as the Kafka key and waits for acknowledgment from all in-sync replicas. Kafka preserves order within a partition.
- The Kafka cluster runs three KRaft brokers. The main topic has three partitions, a replication factor of three, and a minimum of two in-sync replicas.
- The `analytics-group` and `fraud-group` each run two consumer replicas. Their results go to `analytics_events` and `fraud_events`, respectively.
- Consumers commit offsets after writing results or sending a failed event to `financial-events-dlq`. PostgreSQL uses `event_id` to prevent replayed events from creating duplicate rows.

All Kubernetes workloads run in the `banking-a4` namespace.

## Repository structure

```text
.
|-- app/                   Producer API, consumers, schemas, database, and admin commands
|-- kafka/                 Broker image and KRaft entrypoint
|-- k8s/                   Namespace, configuration, workloads, and topic initialization
|-- scripts/
|   |-- demo.py            Submit sample events
|   |-- load.py            Generate a stream of events
|   |-- replay.py          Publish the same event twice
|   |-- ordering.py        Publish interleaved events for two accounts
|   `-- automated_tests.py Run experiments and collect their outputs
|-- evidence/              Recorded experiment results and supporting output
|-- Dockerfile             Shared producer and consumer image
|-- requirements.txt       Application dependencies
|-- setup-minikube.cmd     Build and deploy the system locally
|-- run-required-tests.cmd
|-- run-bonus-tests.cmd
`-- run-complete-suite.cmd
```

## Prerequisites

The commands below use Windows Command Prompt (CMD). Install Git, Docker Desktop, and Minikube, then start Docker Desktop in Linux container mode. For automated tests, also install Python 3.11 or newer.

```cmd
git clone https://github.com/Zolanvar74/distributed-financial-events-a4.git
cd distributed-financial-events-a4
```

## Run on Minikube

### Build from source

```cmd
setup-minikube.cmd
```

The setup script starts Minikube if needed, builds and loads both project images, applies the Kubernetes manifests, and waits for the workloads and Kafka topic initialization job.

### Use prebuilt images from Docker Hub

The [application image](https://hub.docker.com/r/zolanvar74/bank-event-app/tags) serves the producer and both consumers. The [custom Kafka image](https://hub.docker.com/r/zolanvar74/bank-kafka/tags) serves the brokers and topic initialization job.

Once both tags are available to your Docker Hub account, run these commands from the repository root in a fresh Minikube environment. If the repositories are private, run `docker login` before pulling. The local tags match the names in the Kubernetes manifests.

```cmd
minikube start --driver=docker --cpus=6 --memory=6144 --disk-size=30g
docker pull zolanvar74/bank-event-app:1.0
docker pull zolanvar74/bank-kafka:3.9.1
docker pull postgres:16.6-alpine
docker tag zolanvar74/bank-event-app:1.0 bank-event-app:1.0
docker tag zolanvar74/bank-kafka:3.9.1 bank-kafka:3.9.1
minikube image load bank-event-app:1.0
minikube image load bank-kafka:3.9.1
minikube image load postgres:16.6-alpine
minikube kubectl -- apply -k k8s
```

Wait for Kafka, PostgreSQL, topic initialization, and the application deployments:

```cmd
minikube kubectl -- -n banking-a4 rollout status statefulset/postgres --timeout=300s
minikube kubectl -- -n banking-a4 rollout status statefulset/kafka --timeout=600s
minikube kubectl -- -n banking-a4 wait --for=condition=complete job/kafka-topic-init --timeout=300s
minikube kubectl -- -n banking-a4 rollout status deployment/producer --timeout=300s
minikube kubectl -- -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
minikube kubectl -- -n banking-a4 rollout status deployment/fraud-consumer --timeout=300s
```

## Send an event

Open the producer port in one CMD window and leave it running:

```cmd
minikube kubectl -- -n banking-a4 port-forward svc/producer 8000:8000
```

Open [Swagger UI](http://127.0.0.1:8000/docs) to try `POST /events`, or run the following in another CMD window:

```cmd
curl http://127.0.0.1:8000/ready
curl -X POST http://127.0.0.1:8000/events -H "Content-Type: application/json" -d "{\"event_id\":\"manual-event-0001\",\"account_id\":\"ACC-9001\",\"event_type\":\"DEPOSIT\",\"amount\":\"1500.00\",\"currency\":\"IRR\"}"
```

The producer returns HTTP 202 with the Kafka topic, partition, and offset. Use a new `event_id` to create a new result. After the consumers have had time to process the event, check the database counts and consumer logs:

```cmd
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin verify
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
minikube kubectl -- -n banking-a4 logs -l app=fraud-consumer --prefix --tail=100
```

To inspect Kafka partitions, replicas, committed offsets, and lag:

```cmd
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group fraud-group
```

## Automated experiments

Run a script from the repository root after the workloads are ready. The test runner opens its own temporary port forward.

| Script | Coverage |
| --- | --- |
| `run-required-tests.cmd` | Parallel processing, consumer failover and rebalancing, replay and deduplication, per-account ordering, dead-letter handling, and offset restart |
| `run-bonus-tests.cmd` | Kafka broker failure and replica recovery |
| `run-complete-suite.cmd` | Both sets of experiments |

The runner checks workload readiness, PostgreSQL connectivity, and Kafka topic configuration before starting. Review the console for pass, fail, and skip results. The offset reset and broker failure experiments prompt for confirmation because they change consumer offsets or temporarily scale down Kafka.

## Manual experiments

Run these experiments on the local Minikube deployment from the repository root. Keep the [producer port forward](#send-an-event) open in its own CMD window. Use another window for the Python scripts and a third when a load generator must keep running during a failure. Run replay and ordering on a fresh dataset if you want to observe the initial inserts, since those scripts reuse fixed IDs.

### 1. Parallel consumer processing

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 180 --interval 0.02
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group fraud-group
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=150
minikube kubectl -- -n banking-a4 logs -l app=fraud-consumer --prefix --tail=150
```

Check that both groups process the stream independently, partitions are assigned across the two members in each group, and lag returns to zero. Use the pod prefixes on `PROCESSED` log entries to confirm that both replicas handled events.

### 2. Consumer pod failure and rebalancing

Start a load in one terminal:

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 300 --interval 0.1
```

While it runs, list the analytics pods and replace `POD_NAME` with one of their names:

```cmd
minikube kubectl -- -n banking-a4 get pods -l app=analytics-consumer
minikube kubectl -- -n banking-a4 delete pod POD_NAME
minikube kubectl -- -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=150
```

Look for processing by the surviving pod during the failure, a replacement member joining the group, and lag returning to zero after the load finishes.

### 3. Replay and deduplication

```cmd
python scripts\replay.py --base-url http://127.0.0.1:8000
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
minikube kubectl -- -n banking-a4 logs -l app=fraud-consumer --prefix --tail=100
minikube kubectl -- -n banking-a4 exec postgres-0 -- psql -U banking_app -d banking -c "SELECT 'analytics' AS consumer, count(*) FROM analytics_events WHERE event_id = 'replay-demo-event-0001' UNION ALL SELECT 'fraud', count(*) FROM fraud_events WHERE event_id = 'replay-demo-event-0001';"
```

Check that the two Kafka deliveries have different offsets and both use the same event ID. After processing, the query should return one row count for each consumer and the logs should show `duplicate_skipped`.

### 4. Per-account partitioning and ordering

```cmd
python scripts\ordering.py --base-url http://127.0.0.1:8000
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin order ACC-ORDER-A
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin order ACC-ORDER-B
```

Compare the producer output with the stored rows once processing finishes. Each account should use one partition and its offsets should increase in publication order. Both accounts can share a partition.

### 5. Invalid event and dead-letter queue

```cmd
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin verify
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin send-invalid
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=100
minikube kubectl -- -n banking-a4 logs -l app=fraud-consumer --prefix --tail=100
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-bootstrap:9092 --topic financial-events-dlq --from-beginning --timeout-ms 10000
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin verify
```

Run with no other producers active so the counts are comparable. Look for `SENT_TO_DLQ` in each group's logs and inspect the DLQ records for the source topic, raw value, and error. The result counts should stay the same. The console consumer can report a timeout after reading the available records.

### 6. Offset reset and replay safety

This experiment resets the analytics group's committed offsets to the earliest retained records. Use the local lab cluster and stop other producers while comparing database counts.

```cmd
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin verify
minikube kubectl -- -n banking-a4 scale deployment/analytics-consumer --replicas=0
minikube kubectl -- -n banking-a4 wait --for=delete pod -l app=analytics-consumer --timeout=120s
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --group analytics-group --topic financial-events --reset-offsets --to-earliest --execute
minikube kubectl -- -n banking-a4 scale deployment/analytics-consumer --replicas=2
minikube kubectl -- -n banking-a4 rollout status deployment/analytics-consumer --timeout=300s
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-bootstrap:9092 --describe --group analytics-group
minikube kubectl -- -n banking-a4 logs -l app=analytics-consumer --prefix --tail=150
minikube kubectl -- -n banking-a4 exec deployment/producer -- python -m app.admin verify
```

Wait for the group to become inactive before resetting offsets. If the pod wait finds no pods, they have already been removed. After the replay, check for zero lag, `duplicate_skipped` entries, and unchanged database counts.

### Bonus. Kafka broker failure and replica recovery

Record the partition leaders and in-sync replicas (ISR) before the failure:

```cmd
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
```

Start a load in one terminal:

```cmd
python scripts\load.py --base-url http://127.0.0.1:8000 --count 500 --interval 0.1
```

While events are being sent, scale the StatefulSet to two replicas and inspect the topic again:

```cmd
minikube kubectl -- -n banking-a4 scale statefulset/kafka --replicas=2
minikube kubectl -- -n banking-a4 wait --for=delete pod/kafka-2 --timeout=120s
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
```

Check for a leader on a surviving broker and two in-sync replicas per partition, then check the load generator for successful acknowledgments. A leader election can cause temporary retries. With `acks=all` and `min.insync.replicas=2`, Kafka can accept writes when both surviving replicas are in sync.

Restore the third broker and check that it rejoins the ISR:

```cmd
minikube kubectl -- -n banking-a4 scale statefulset/kafka --replicas=3
minikube kubectl -- -n banking-a4 rollout status statefulset/kafka --timeout=600s
minikube kubectl -- -n banking-a4 exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-bootstrap:9092 --describe --topic financial-events
```

Repeat the topic check if the broker is ready but still catching up. Record the leader, `Replicas`, and `Isr` fields before, during, and after the failure.

## Recorded results and evidence

The [evidence directory](evidence/) contains previous runs. The [December 17 full-suite summary](evidence/video-demo-20261217-230430/SUMMARY.txt) reports all six required experiments and the broker recovery experiment as passed in that run. Use the [test evidence index](evidence/video-demo-20261217-230430/tests/INDEX.md) to locate the outputs for each experiment.

| File or directory in a run | What to look for |
| --- | --- |
| `SUMMARY.txt`, `SUMMARY.md`, `RESULTS.csv` | Per-experiment outcomes and measured results |
| `commands/` | Individual command output, including offset resets and DLQ inspection |
| `snapshots/` | Kafka topic, ISR, consumer group, Kubernetes, and database state by stage |
| `live/`, `console-transcript.log` | Load generator output, live logs, and the chronological transcript |
| `source-snapshot/` | A copy of the source and manifests used for the run, with the local Secret redacted |

The [latest-run pointer](evidence/LATEST-RUN.txt) lists the run folder and ZIP archive names. When viewing it on GitHub, use the final path segment to find the corresponding item under `evidence/`. For manual runs, save your own command output, compare database counts before and after, and capture Kafka group lag or ISR at the stages relevant to the experiment.

## Stop or remove the environment

Run `minikube stop` to stop the cluster and keep its state. To remove this deployment, run `minikube kubectl -- delete namespace banking-a4`. Deleting the namespace removes the persistent volume claims and can delete stored data. Use `minikube delete` to remove the entire local cluster.

## Design notes

The database write and Kafka offset commit are separate operations. A crash between them can cause redelivery. The database's unique event ID makes the result idempotent.

Consumers retry processing with backoff before sending exhausted failures to the dead-letter topic. The project does not replay the dead-letter topic automatically.

The default Minikube cluster runs the three brokers on one node. The setup demonstrates broker failure and recovery within that node. The repository uses local development credentials and is intended for a lab environment.
