package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os/exec"
	"sync"

	"google.golang.org/grpc"
	pb "github.com/gitPROhan/P2/protofiles"
)

// server implements the MapReduceService.
type server struct {
	pb.UnimplementedMapReduceServiceServer
}

func (s *server) RequestTask(ctx context.Context, req *pb.RequestTaskRequest) (*pb.RequestTaskResponse, error) {
	log.Printf("Master: Received task request from worker %s", req.WorkerId)
	// Return a dummy task message.
	return &pb.RequestTaskResponse{Task: "dummy task"}, nil
}

func (s *server) ReportTaskCompletion(ctx context.Context, req *pb.ReportTaskCompletionRequest) (*pb.ReportTaskCompletionResponse, error) {
	log.Printf("Master: Received task completion from worker %s with status: %s", req.WorkerId, req.Status)
	return &pb.ReportTaskCompletionResponse{Message: "Task reported"}, nil
}

func main() {
	numReducers := flag.Int("r", 1, "number of reducers")
	numFiles := flag.Int("n", 1, "number of input files")
	flag.Parse()

	numWorkers := *numFiles
	if *numReducers > numWorkers {
		numWorkers = *numReducers
	}
	log.Printf("Master: Spawning %d worker(s)", numWorkers)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Master: failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterMapReduceServiceServer(grpcServer, &server{})

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cmd := exec.Command("go", "run", "./client/main.go", fmt.Sprintf("--worker_id=%d", id))
			if err := cmd.Start(); err != nil {
				log.Printf("Master: failed to start worker %d: %v", id, err)
				return
			}
			log.Printf("Master: Spawned worker %d", id)
			cmd.Wait()
		}(i)
	}

	log.Println("Master: gRPC server listening on :50051")
	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Master: failed to serve: %v", err)
		}
	}()

	wg.Wait()
	log.Println("Master: All workers have completed their tasks.")
}
