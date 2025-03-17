package main

import (
	"context"
	"flag"
	"log"
	"math"
	"net"
	"sync"
	"time"

	lbpb "github.com/gitPROhan/P1/protofiles"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

func FetchServerList() []string {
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

func (s *server) ReportLoad(ctx context.Context, req *lbpb.Load) (*lbpb.LoadResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loadStatus[req.ServerAddress] = int(req.Load)
	// log.Printf("Server %s reports load: %d\n", req.ServerAddress, req.Load)
	return &lbpb.LoadResponse{Message: "Load Updated"}, nil
}

func (s *server) GetServer(ctx context.Context, req *lbpb.Void) (*lbpb.ServerAssigned, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	servers := FetchServerList()
	if len(servers) == 0 {
		return &lbpb.ServerAssigned{ServerAddress: ""}, nil
	}

	var selectedServer string

	if s.Strategy == "pick_first" {
		selectedServer = servers[0]
	} else if s.Strategy == "round_robin" {
		selectedServer = servers[s.counter%len(servers)]
		s.counter++
	} else if s.Strategy == "least_load" {
		minLoad := math.MaxInt
		for _, server := range servers {
			load := s.loadStatus[server]
			if load < minLoad {
				minLoad = load
				selectedServer = server
			}
		}
	} else {
		selectedServer = servers[0]
	}

	log.Printf("Selected server: %s (Strategy: %s)\n", selectedServer, s.Strategy)
	return &lbpb.ServerAssigned{ServerAddress: selectedServer}, nil
}

func main() {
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
