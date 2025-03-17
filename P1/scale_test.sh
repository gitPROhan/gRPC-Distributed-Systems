#!/bin/bash

NUM_SERVERS=10
NUM_CLIENTS=50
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
go run lb/main.go --strategy=round_robin >"$LB_LOG" 2>&1 &
LB_PID=$!
sleep 2

echo "Spawning $NUM_SERVERS backend servers..."
for ((i = 0; i < NUM_SERVERS; i++)); do
    CORE=$((i % TOTAL_CORES))
    echo "Starting Server $i on CPU Core $CORE"
    taskset -c $CORE go run server/main.go >>"$SERVER_LOG" 2>&1 &
    sleep 0.5
done

sleep 2

echo "Spawning $NUM_CLIENTS concurrent clients..."
CLIENT_PIDS=()
declare -A CLIENT_TIMES

START_TIME=$(date +%s.%N)

for ((i = 1; i <= NUM_CLIENTS; i++)); do
    (
        REQ_START=$(date +%s.%N)
        go run client/main.go >>"$CLIENT_LOG" 2>&1
        REQ_END=$(date +%s.%N)
        REQ_TIME=$(echo "$REQ_END - $REQ_START" | bc)

        echo "$REQ_TIME" >"/tmp/client_$i_time"
    ) &
    sleep 0.5
    CLIENT_PIDS+=($!)
done

for pid in "${CLIENT_PIDS[@]}"; do
    wait "$pid"
done

END_TIME=$(date +%s.%N)
TOTAL_TIME=$(echo "$END_TIME - $START_TIME" | bc)

TOTAL_RESPONSE_TIME=0
for ((i = 1; i <= NUM_CLIENTS; i++)); do
    if [ -f "/tmp/client_$i_time" ]; then
        RESPONSE_TIME=$(cat "/tmp/client_$i_time")
        TOTAL_RESPONSE_TIME=$(echo "$TOTAL_RESPONSE_TIME + $RESPONSE_TIME" | bc)
        rm "/tmp/client_$i_time"
    fi
done

if (($(echo "$TOTAL_TIME > 0" | bc -l))); then
    THROUGHPUT=$(echo "scale=2; $NUM_CLIENTS / $TOTAL_TIME" | bc)
else
    THROUGHPUT=0
fi

if ((NUM_CLIENTS > 0)); then
    AVG_RESPONSE_TIME=$(echo "scale=3; $TOTAL_RESPONSE_TIME / $NUM_CLIENTS" | bc)
else
    AVG_RESPONSE_TIME=0
fi

echo "Stopping Load Balancer..."
kill $LB_PID

echo "Scale test completed. Logs stored in $LOG_DIR"

echo "Final Metrics Summary:"
echo "Total Requests Completed: $NUM_CLIENTS"
echo "Total Test Duration: $TOTAL_TIME seconds"
echo "Throughput: $THROUGHPUT requests/sec"
echo "Average Response Time: $AVG_RESPONSE_TIME seconds"
