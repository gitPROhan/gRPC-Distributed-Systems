#!/bin/bash

# Number of backend servers
NUM_SERVERS=15

# Number of concurrent clients
NUM_CLIENTS=100

# Log file directory
LOG_DIR="logs"
mkdir -p $LOG_DIR
SERVER_LOG="$LOG_DIR/server_log.txt"
CLIENT_LOG="$LOG_DIR/client_log.txt"
LB_LOG="$LOG_DIR/lb_log.txt"

# Kill existing Load Balancer, servers, and clients
echo "Stopping any existing LB, servers, and clients..."

# Kill processes by name
pkill -f "go run lb/main.go"
pkill -f "go run server/main.go"
pkill -f "go run client/main.go"

# Kill any process using port 50050 (LB port)
LB_PID=$(lsof -ti :50050)
if [ ! -z "$LB_PID" ]; then
    # echo "Force killing process on port 50050 (PID: $LB_PID)"
    kill -9 $LB_PID
fi

# Wait to ensure cleanup
sleep 2

echo "Starting Load Balancer..."
go run lb/main.go --strategy=least_load > "$LB_LOG" 2>&1 &
LB_PID=$!
sleep 2  # Allow LB to initialize

echo "Spawning $NUM_SERVERS backend servers..."
for ((i=1; i<=NUM_SERVERS; i++)); do
    go run server/main.go >> "$SERVER_LOG" 2>&1 &
    sleep 0.5  # Staggered start
done

sleep 5  # Ensure servers register with the LB

echo "Spawning $NUM_CLIENTS concurrent clients..."
for ((i=1; i<=NUM_CLIENTS; i++)); do
    go run client/main.go >> "$CLIENT_LOG" 2>&1 &
    sleep 1.5
done

# Wait for all clients to finish
sleep 10

# Kill LB server after test
echo "Stopping Load Balancer..."
kill $LB_PID

echo "Scale test completed. Logs stored in $LOG_DIR"
