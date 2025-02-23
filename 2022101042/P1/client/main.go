package main

import (
	"context"
	"fmt"
	"log"

	lbpb "github.com/gitPROhan/P1/protofiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient(":50050", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Could not connect to Load Balancer")
	}
	defer conn.Close()

	lbClient := lbpb.NewLoadBalancerClient(conn)
	resp, _ := lbClient.GetServer(context.Background(), &lbpb.Void{})

	serverConn, err := grpc.NewClient(resp.ServerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Could not connect to server")
	}
	defer serverConn.Close()

	serverClient := lbpb.NewBackendServerClient(serverConn)
	result, _ := serverClient.ComputeTask(context.Background(), &lbpb.ComputeRequest{Data: 10})
	// time.Sleep(10 * time.Second)

	fmt.Println("Result:", result.Result)
}
