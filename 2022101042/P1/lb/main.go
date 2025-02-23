package main

import (
	"context"
	"flag"
	"log"
	"net"
	"sync"
	"time"

	lbpb "github.com/gitPROhan/P1/protofiles"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

// Get live servers from etcd
func getAvailableServersFromEtcd() []string {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to connect to etcd: %v", err)
	}
	defer cli.Close()

	resp, err := cli.Get(context.Background(), "/servers/", clientv3.WithPrefix())
	if err != nil {
		log.Fatalf("Failed to retrieve servers from etcd: %v", err)
	}

	var servers []string
	for _, kv := range resp.Kvs {
		servers = append(servers, string(kv.Value))
	}
	return servers
}

type server struct {
	lbpb.UnimplementedLoadBalancerServer
	mu         sync.Mutex
	loadStatus map[string]int
	counter    int
	Strategy   string
}

// Register server with etcd using a TTL lease
func (s *server) RegisterServer(ctx context.Context, req *lbpb.ServerInfo) (*lbpb.RegisterResponse, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"localhost:2379"},
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to connect to etcd: %v", err)
	}
	defer cli.Close()

	// Create a lease with a TTL of 10 seconds
	leaseResp, err := cli.Grant(context.Background(), 10)
	if err != nil {
		log.Fatalf("Failed to create lease: %v", err)
	}

	// Register server with the lease
	_, err = cli.Put(context.Background(), "/servers/"+req.ServerAddress, req.ServerAddress, clientv3.WithLease(leaseResp.ID))
	if err != nil {
		log.Fatalf("Failed to register server in etcd: %v", err)
	}

	log.Printf("Registered server: %s with lease ID %d\n", req.ServerAddress, leaseResp.ID)
	return &lbpb.RegisterResponse{Message: "Server Registered"}, nil
}

func (s *server) ReportLoad(ctx context.Context, req *lbpb.ServerLoad) (*lbpb.LoadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loadStatus[req.ServerAddress] = int(req.Load)
	// log.Printf("Server %s reports load: %d\n", req.ServerAddress, req.Load)
	return &lbpb.LoadResponse{Message: "Load Updated"}, nil
}

func (s *server) GetServer(ctx context.Context, req *lbpb.Void) (*lbpb.LBResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	servers := getAvailableServersFromEtcd()
	if len(servers) == 0 {
		return &lbpb.LBResponse{ServerAddress: ""}, nil
	}

	// fmt.Println("Available servers from etcd:")
	// for _, server := range servers {
	// 	fmt.Println(server)
	// }

	var selectedServer string
	switch s.Strategy {
	case "pick_first":
		selectedServer = servers[0]
	case "round_robin":
		selectedServer = servers[s.counter%len(servers)]
		s.counter++
	case "least_load":
		minLoad := int(^uint(0) >> 1)
		for _, server := range servers {
			load := s.loadStatus[server]
			if load < minLoad {
				minLoad = load
				selectedServer = server
			}
		}
	default:
		selectedServer = servers[0]
	}

	log.Printf("Selected server: %s (Strategy: %s)\n", selectedServer, s.Strategy)
	return &lbpb.LBResponse{ServerAddress: selectedServer}, nil
}

func main() {
	// Parse command-line arguments
	port := flag.String("port", "50050", "Port to run the load balancer on")
	strategy := flag.String("strategy", "round_robin", "Load balancing strategy (pick_first, round_robin, least_load)")
	flag.Parse()

	listener, err := net.Listen("tcp", ":"+*port)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", *port, err)
	}

	grpcServer := grpc.NewServer()
	lbpb.RegisterLoadBalancerServer(grpcServer, &server{loadStatus: make(map[string]int), Strategy: *strategy})

	log.Printf("Load Balancer is running on port %s with strategy: %s...\n", *port, *strategy)

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
