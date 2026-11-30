#!/usr/bin/env bash
set -euo pipefail

# Bootstrap Kafka ACLs for Stage 3 role-separated principals (TLS/SASL_SSL).
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka-0.kafka-headless:9092}"
CMD_CONFIG="${KAFKA_ADMIN_CONFIG:-/etc/kafka/admin-ssl.properties}"

echo "Configuring Stage 3 Kafka ACLs on ${BOOTSTRAP}..."

# Ingress service: Write-only to invoice-events
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-ingress" \
  --operation Write --operation Describe --topic invoice-events

# Streams / External Ledger processor: Read invoice-events, Write deltas & DLT, manage EOS transactions
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-streams" \
  --operation Read --operation Describe --topic invoice-events \
  --group einvoice-reward-streams

kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-streams" \
  --operation Write --operation Describe --topic company-reward-deltas --topic invoice-events.DLT

kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-streams" \
  --operation Write --operation Describe --transactional-id "*"

# Projector service: Read company-reward-deltas, Write delta DLT
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-projector" \
  --operation Read --operation Describe --topic company-reward-deltas \
  --group einvoice-gamification

kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-projector" \
  --operation Write --operation Describe --topic company-reward-deltas.DLT

# Admin DR service: Read-only replay access on company-reward-deltas
kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$CMD_CONFIG" \
  --add --allow-principal "User:gamification-admin" \
  --operation Read --operation Describe --topic company-reward-deltas \
  --group "leaderboard-rebuild-" --resource-pattern-type prefixed
