package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"time"

	lbpb "github.com/gitPROhan/P1/protofiles"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type server struct {
	lbpb.UnimplementedBackendServerServer
	address string
	load    int
}

func SendHeartbeat(serverAddress string) {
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

func (s *server) PerformComputation(ctx context.Context, req *lbpb.ComputationRequest) (*lbpb.ComputationResponse, error) {
	size := 1000
	A := make([][]int, size)
	B := make([][]int, size)
	C := make([][]int, size)
	for i := 0; i < size; i++ {
		A[i] = make([]int, size)
		B[i] = make([]int, size)
		C[i] = make([]int, size)
		for j := 0; j < size; j++ {
			A[i][j] = (i + j) % 10
			B[i][j] = (i * j) % 10
		}
	}
	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			for k := 0; k < size; k++ {
				C[i][j] += A[i][k] * B[k][j]
			}
		}
	}
	var sum int
	for i := 0; i < size; i++ {
		for j := 0; j < size; j++ {
			sum += C[i][j]
		}
	}
	// time.Sleep(10 * time.Second)
	return &lbpb.ComputationResponse{Result: int32(sum)}, nil
}

func getCPULoad() int {
	cmd := exec.Command("sh", "-c", "top -bn1 | grep 'Cpu(s)' | awk '{print $2 + $4}'")
	output, err := cmd.Output()
	if err != nil {
		log.Printf("Failed to get CPU load: %v", err)
		return -1
	}
	outputString := strings.TrimSpace(string(output))
	load, err := strconv.ParseFloat(outputString, 64)
	if err != nil {
		log.Printf("Failed to parse CPU load: %v", err)
		return -1
	}
	return int(load)
}

func ReportLoadToLB(serverAddress string, s *server) {
	conn, err := grpc.NewClient("localhost:50050", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect to load balancer: %v", err)
	}
	defer conn.Close()

	client := lbpb.NewLoadBalancerClient(conn)

	for {
		time.Sleep(1 * time.Second)
		load := getCPULoad()
		_, err := client.ReportLoad(context.Background(), &lbpb.Load{
			ServerAddress: serverAddress,
			Load:          int32(load),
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

	go SendHeartbeat(serverAddress)

	s := &server{address: serverAddress, load: 0}
	go ReportLoadToLB(serverAddress, s)

	grpcServer := grpc.NewServer()
	lbpb.RegisterBackendServerServer(grpcServer, s)
	log.Printf("Backend Server running on %s...\n", serverAddress)

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
