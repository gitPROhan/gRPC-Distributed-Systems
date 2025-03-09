package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	lbpb "github.com/gitPROhan/P1/protofiles"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func keepAliveEtcd(serverAddress string) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to connect to etcd: %v", err)
	}
	defer cli.Close()

	leaseResp, err := cli.Grant(context.Background(), 10)
	if err != nil {
		log.Fatalf("Failed to create lease: %v", err)
	}

	_, err = cli.Put(context.Background(), "/servers/"+serverAddress, serverAddress, clientv3.WithLease(leaseResp.ID))
	if err != nil {
		log.Fatalf("Failed to register server in etcd: %v", err)
	}

	ch, err := cli.KeepAlive(context.Background(), leaseResp.ID)
	if err != nil {
		log.Fatalf("Failed to keep lease alive: %v", err)
	}

	log.Printf("Server %s is alive and registered.\n", serverAddress)

	for range ch {
		// Lease renewed
	}
}

type server struct {
	lbpb.UnimplementedBackendServerServer
	address string
	load    int
}

func (s *server) ComputeTask(ctx context.Context, req *lbpb.ComputeRequest) (*lbpb.ComputeResponse, error) {
	s.load++
	defer func() { s.load-- }()
	result := req.Data * 2
	time.Sleep(10 * time.Second)
	return &lbpb.ComputeResponse{Result: result}, nil
}

func startLoadReporting(serverAddress string, s *server) {
	conn, err := grpc.NewClient("localhost:50050", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to load balancer: %v", err)
	}
	defer conn.Close()

	client := lbpb.NewLoadBalancerClient(conn)

	for {
		time.Sleep(1 * time.Second)
		_, err := client.ReportLoad(context.Background(), &lbpb.ServerLoad{
			ServerAddress: serverAddress,
			Load:          int32(s.load),
		})
		if err != nil {
			log.Printf("Failed to report load: %v", err)
		} else {
			// log.Printf("Reported load: %d for server %s\n", s.load, serverAddress)
		}
	}
}

func main() {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatalf("Failed to find a free port: %v", err)
	}

	port := listener.Addr().(*net.TCPAddr).Port
	serverAddress := fmt.Sprintf("localhost:%d", port)

	go keepAliveEtcd(serverAddress)

	s := &server{address: serverAddress, load: 0}
	go startLoadReporting(serverAddress, s)

	grpcServer := grpc.NewServer()
	lbpb.RegisterBackendServerServer(grpcServer, s)
	log.Printf("Backend Server running on %s...\n", serverAddress)

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
