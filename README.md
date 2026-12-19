# Real-Time Financial Event Processing with Kafka

This project runs a financial event pipeline on Kubernetes. A FastAPI producer publishes events to Apache Kafka. Two independent consumer groups process each event and store their results in PostgreSQL.

## Architecture

- The producer publishes to `financial-events` with `account_id` as the Kafka key and waits for acknowledgment from all in-sync replicas. Kafka preserves order within a partition.
- The Kafka cluster runs three KRaft brokers. The main topic has three partitions, a replication factor of three, and a minimum of two in-sync replicas.
- The `analytics-group` and `fraud-group` each run two consumer replicas. Their results go to `analytics_events` and `fraud_events`, respectively.
- Consumers commit offsets after writing results or sending a failed event to `financial-events-dlq`. PostgreSQL uses `event_id` to prevent replayed events from creating duplicate rows.

The application code lives in `app/`, Kafka's custom image in `kafka/`, Kubernetes manifests in `k8s/`, and event generators and test tools in `scripts/`. All Kubernetes workloads run in the `banking-a4` namespace.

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

## Stop or remove the environment

Run `minikube stop` to stop the cluster and keep its state. To remove this deployment, run `minikube kubectl -- delete namespace banking-a4`. Deleting the namespace removes the persistent volume claims and can delete stored data. Use `minikube delete` to remove the entire local cluster.

## Design notes

The database write and Kafka offset commit are separate operations. A crash between them can cause redelivery. The database's unique event ID makes the result idempotent.

Consumers retry processing with backoff before sending exhausted failures to the dead-letter topic. The project does not replay the dead-letter topic automatically.

The default Minikube cluster runs the three brokers on one node. The setup demonstrates broker failure and recovery within that node. The repository uses local development credentials and is intended for a lab environment.
