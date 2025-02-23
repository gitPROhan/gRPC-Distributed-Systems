# Directories
PROTO_DIR = protofiles
LB_DIR = lb
SERVER_DIR = server
CLIENT_DIR = client

# Proto files
PROTO_FILES = $(PROTO_DIR)/*.proto
PROTO_OUT_DIR = .

# Protobuf compilation flags
GO_FLAGS = --go_out=$(PROTO_OUT_DIR) --go_opt=paths=source_relative \
           --go-grpc_out=$(PROTO_OUT_DIR) --go-grpc_opt=paths=source_relative

# Default Load Balancer Port & Strategy
LB_PORT = 50050
LB_STRATEGY ?= round_robin  # Default strategy if not provided

.PHONY: proto lb server client clean

# Compile protobuf files
proto:
	protoc $(GO_FLAGS) $(PROTO_FILES)

# Run Load Balancer with configurable strategy
lb:
	go run $(LB_DIR)/main.go --port=$(LB_PORT) --strategy=$(LB_STRATEGY)

# Run Server
server:
	go run $(SERVER_DIR)/main.go

# Run Client
client:
	go run $(CLIENT_DIR)/main.go

# Clean generated protobuf files
clean:
	rm -f $(PROTO_DIR)/*.pb.go
