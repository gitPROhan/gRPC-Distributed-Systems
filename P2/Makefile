PROTO_DIR = protofiles
PROTO_FILES = $(PROTO_DIR)/main.proto

.PHONY: all proto server client clean

all: proto server client

proto:
	protoc --go_out=. --go-grpc_out=. $(PROTO_FILES)

server:
	go build -o server/server ./server

client:
	go build -o client/client ./client

clean:
	rm -f server/server client/client
