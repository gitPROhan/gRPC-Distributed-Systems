PROTO_DIR = protofiles
PROTO_FILES = $(PROTO_DIR)/main.proto

.PHONY: all proto server client clean

all: proto

proto:
	protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. $(PROTO_FILES)

server:
	go run ./server/main.go $(ARGS)

client:
	go run ./client/main.go

clean:
	# Clean up generated proto files.
	rm -f $(PROTO_DIR)/*.pb.go
