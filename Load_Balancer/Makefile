PROTO_DIR = protofiles
LB_DIR = lb
SERVER_DIR = server
CLIENT_DIR = client

PROTO_FILES = $(PROTO_DIR)/*.proto
PROTO_OUT_DIR = .

GO_FLAGS = --go_out=$(PROTO_OUT_DIR) --go_opt=paths=source_relative \
           --go-grpc_out=$(PROTO_OUT_DIR) --go-grpc_opt=paths=source_relative

LB_PORT = 50050
LB_STRATEGY ?= round_robin

.PHONY: proto lb server client clean

proto:
	protoc $(GO_FLAGS) $(PROTO_FILES)

lb:
	go run $(LB_DIR)/main.go --port=$(LB_PORT) --strategy=$(LB_STRATEGY)

server:
	go run $(SERVER_DIR)/main.go

client:
	go run $(CLIENT_DIR)/main.go

clean:
	rm -f $(PROTO_DIR)/*.pb.go
