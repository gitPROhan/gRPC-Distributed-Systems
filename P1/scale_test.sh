#!/bin/bash

NUM_SERVERS=8
NUM_CLIENTS=30
TOTAL_CORES=$(nproc)

LOG_DIR="logs"
mkdir -p $LOG_DIR
SERVER_LOG="$LOG_DIR/server_log.txt"
CLIENT_LOG="$LOG_DIR/client_log.txt"
LB_LOG="$LOG_DIR/lb_log.txt"

echo "Stopping any existing LB, servers, and clients..."

pkill -f "go run lb/main.go"
pkill -f "go run server/main.go"
pkill -f "go run client/main.go"

LB_PID=$(lsof -ti :50050)
if [ ! -z "$LB_PID" ]; then
    kill -9 $LB_PID
fi

sleep 2

echo "Starting Load Balancer..."
go run lb/main.go --strategy=least_load > "$LB_LOG" 2>&1 &
LB_PID=$!
sleep 2

echo "Spawning $NUM_SERVERS backend servers (Distributed across $TOTAL_CORES CPU cores)..."
for ((i=0; i<NUM_SERVERS; i++)); do
    CORE=$((i % TOTAL_CORES))
    echo "Starting Server $i on CPU Core $CORE"
    taskset -c $CORE go run server/main.go >> "$SERVER_LOG" 2>&1 &
    sleep 0.5
done

sleep 5

echo "Spawning $NUM_CLIENTS concurrent clients..."
for ((i=1; i<=NUM_CLIENTS; i++)); do
    go run client/main.go >> "$CLIENT_LOG" 2>&1 &
    sleep 1.5
done

sleep 10

echo "Stopping Load Balancer..."
kill $LB_PID

echo "Scale test completed. Logs stored in $LOG_DIR"

echo "Monitoring performance using htop..."
