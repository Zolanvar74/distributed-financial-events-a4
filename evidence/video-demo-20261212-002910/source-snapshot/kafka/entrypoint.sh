#!/usr/bin/env bash
set -euo pipefail

: "${POD_NAME:?POD_NAME is required}"
: "${CLUSTER_ID:?CLUSTER_ID is required}"

ordinal="${POD_NAME##*-}"
node_id="$((ordinal + 1))"

cat > /tmp/server.properties <<EOF
process.roles=broker,controller
node.id=${node_id}
controller.quorum.voters=1@kafka-0.kafka-headless.banking-a4.svc.cluster.local:9093,2@kafka-1.kafka-headless.banking-a4.svc.cluster.local:9093,3@kafka-2.kafka-headless.banking-a4.svc.cluster.local:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://kafka-${ordinal}.kafka-headless.banking-a4.svc.cluster.local:9092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
log.dirs=/var/lib/kafka/data
num.partitions=3
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
delete.topic.enable=true
unclean.leader.election.enable=false
log.retention.hours=168
replica.lag.time.max.ms=30000
EOF

echo "Formatting/checking Kafka storage for node.id=${node_id}, pod=${POD_NAME}"
/opt/kafka/bin/kafka-storage.sh format \
  --ignore-formatted \
  --cluster-id "${CLUSTER_ID}" \
  --config /tmp/server.properties

echo "Starting Kafka KRaft node ${node_id}"
exec /opt/kafka/bin/kafka-server-start.sh /tmp/server.properties
