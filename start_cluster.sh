#!/bin/bash

BOOTSTRAP="localhost:9092"
TOPIC="experiment-topic"
SESSION="kafka-lab"
LOGDIR_BASE="/opt/homebrew/var/lib"

echo "Cleaning old logs..."
rm -rf "$LOGDIR_BASE/kraft-combined-logs-1"
rm -rf "$LOGDIR_BASE/kraft-combined-logs-2"
rm -rf "$LOGDIR_BASE/kraft-combined-logs-3"

echo "Generating cluster UUID..."
CLUSTER_ID=$(kafka-storage random-uuid)

echo "Formatting storage..."
kafka-storage format -t "$CLUSTER_ID" -c ./server-1.properties
kafka-storage format -t "$CLUSTER_ID" -c ./server-2.properties
kafka-storage format -t "$CLUSTER_ID" -c ./server-3.properties

# stop old session if it exists
tmux kill-session -t "$SESSION" 2>/dev/null

echo "Starting brokers inside tmux..."

# Create tmux session
tmux new-session -d -s "$SESSION" -n brokers

# Pane 0 - Broker 1
tmux send-keys -t "$SESSION:0.0" "kafka-server-start ./server-1.properties" C-m

# Split into 3 equal panes
tmux split-window -h -t "$SESSION:0.0"
tmux split-window -h -t "$SESSION:0.1"

# Start remaining brokers
tmux send-keys -t "$SESSION:0.1" "kafka-server-start ./server-2.properties" C-m
tmux send-keys -t "$SESSION:0.2" "kafka-server-start ./server-3.properties" C-m

# Make layout evenly split
tmux select-layout -t "$SESSION:0" even-horizontal

echo "Waiting for broker to become available..."

# Wait until broker 1 responds
until kafka-broker-api-versions --bootstrap-server $BOOTSTRAP >/dev/null 2>&1
do
  sleep 1
done

echo "Broker ready."


echo "Cluster ready. Attaching..."

tmux attach -t "$SESSION"
