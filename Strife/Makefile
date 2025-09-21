PROTO_DIR = protofiles
PROTO_FILES = $(PROTO_DIR)/main.proto

.PHONY: all proto server client gateway clean

all: proto

proto:
	protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. $(PROTO_FILES)

server:
	go run ./server/main.go $(ARGS)

gateway:
	go run ./gateway/main.go

client:
	go run ./client/main.go

clean:
	rm -f $(PROTO_DIR)/*.pb.go
