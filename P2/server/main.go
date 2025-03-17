package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"sync"

	pb "github.com/gitPROhan/P2/protofiles"
	"google.golang.org/grpc"
)

type server struct {
	pb.UnimplementedMapReduceServiceServer
	numFiles         int32
	numReduce        int32
	mappingDoneCount int32
	mappingDoneMu    sync.Mutex
	task             int32
}

func (s *server) RequestTask(ctx context.Context, req *pb.TaskRequest) (*pb.Task, error) {
	taskAssigned := "mapper"
	if s.mappingDoneCount == s.numFiles {
		taskAssigned = "reducer"
	}
	log.Printf("Master: Received task request from worker %d", req.WorkerId)
	return &pb.Task{Task: taskAssigned, NumReduce: s.numReduce, TaskType: s.task}, nil
}

func (s *server) ReportTaskCompletion(ctx context.Context, req *pb.ReportTaskCompletionRequest) (*pb.ReportTaskCompletionResponse, error) {
	log.Printf("Master: Received task completion from worker %d with status: %s", req.WorkerId, req.Status)
	if req.Status == "mapping_done" {
		s.mappingDoneMu.Lock()
		s.mappingDoneCount++
		s.mappingDoneMu.Unlock()
	}
	return &pb.ReportTaskCompletionResponse{Message: "Task reported"}, nil
}

func SpawnWorkers(numWorkers int) {
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cmd := exec.Command("go", "run", "./client/main.go", fmt.Sprintf("--worker_id=%d", id))
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				log.Printf("Master: failed to start worker %d: %v", id, err)
				return
			}
			log.Printf("Master: Spawned worker %d", id)
			cmd.Wait()
		}(i)
	}
	wg.Wait()
}

func main() {
	numReducers := flag.Int("r", 1, "number of reducers")
	numFiles := flag.Int("n", 1, "number of input files")
	task := flag.Int("t", 1, "task to perform (1 - word count, 2 - inverted index)")
	flag.Parse()

	srv := &server{
		numFiles:         int32(*numFiles),
		numReduce:        int32(*numReducers),
		mappingDoneCount: 0,
		mappingDoneMu:    sync.Mutex{},
		task:             int32(*task),
	}

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Master: failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterMapReduceServiceServer(grpcServer, srv)

	go func() {
		log.Println("Master: gRPC server listening on :50051")
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Master: failed to serve: %v", err)
		}
	}()

	SpawnWorkers(*numFiles)
	SpawnWorkers(*numReducers)

	log.Println("Master: All workers have completed their tasks.")
}
