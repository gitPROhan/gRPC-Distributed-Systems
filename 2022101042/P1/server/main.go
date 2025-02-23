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

// Keep server alive in etcd using a lease
func keepAliveEtcd(serverAddress string) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to connect to etcd: %v", err)
	}
	defer cli.Close()

	// Create a lease with TTL
	leaseResp, err := cli.Grant(context.Background(), 10)
	if err != nil {
		log.Fatalf("Failed to create lease: %v", err)
	}

	// Register the server with the lease
	_, err = cli.Put(context.Background(), "/servers/"+serverAddress, serverAddress, clientv3.WithLease(leaseResp.ID))
	if err != nil {
		log.Fatalf("Failed to register server in etcd: %v", err)
	}

	// Keep the lease alive
	ch, err := cli.KeepAlive(context.Background(), leaseResp.ID)
	if err != nil {
		log.Fatalf("Failed to keep lease alive: %v", err)
	}

	log.Printf("Server %s is alive and registered.\n", serverAddress)

	// Listen to lease keep-alive responses
	for range ch {
		// Lease renewed
	}
}

// Backend server struct
type server struct {
	lbpb.UnimplementedBackendServerServer
	address string
	load    int
}

// Simulated computation task
func (s *server) ComputeTask(ctx context.Context, req *lbpb.ComputeRequest) (*lbpb.ComputeResponse, error) {
	s.load++ // Increase load when processing
	defer func() { s.load-- }()

	result := req.Data * 2       // Dummy computation
	time.Sleep(10 * time.Second) // Simulating work

	return &lbpb.ComputeResponse{Result: result}, nil
}

// Periodically reports the load to the load balancer
func startLoadReporting(serverAddress string, s *server) {
	conn, err := grpc.NewClient("localhost:50050", grpc.WithTransportCredentials(insecure.NewCredentials())) // Connect to Load Balancer
	if err != nil {
		log.Fatalf("Failed to connect to load balancer: %v", err)
	}
	defer conn.Close()

	client := lbpb.NewLoadBalancerClient(conn)

	for {
		time.Sleep(1 * time.Second) // Send load report every 2 seconds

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
	// Let the OS assign a free port
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatalf("Failed to find a free port: %v", err)
	}

	// Get the assigned port
	port := listener.Addr().(*net.TCPAddr).Port
	serverAddress := fmt.Sprintf("localhost:%d", port)

	// Start etcd lease renewal
	go keepAliveEtcd(serverAddress)

	// Create server instance
	s := &server{address: serverAddress, load: 0}

	// Start reporting load
	go startLoadReporting(serverAddress, s)

	grpcServer := grpc.NewServer()
	lbpb.RegisterBackendServerServer(grpcServer, s)
	log.Printf("Backend Server running on %s...\n", serverAddress)

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
