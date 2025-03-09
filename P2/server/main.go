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
	"time"

	pb "github.com/gitPROhan/P2/protofiles"
	"google.golang.org/grpc"
)

// server now holds fields to track mapping completion.
type server struct {
	pb.UnimplementedMapReduceServiceServer
	numFiles         int32
	numReduce        int32
	mappingDoneCount int32
	mappingDoneCh    chan struct{}
	mappingDoneMu    sync.Mutex
}

// RequestTask assigns a task based on the worker ID.
// If WorkerId is less than numFiles, task "mapper" is assigned.
// Otherwise, "reducer" is assigned.
func (s *server) RequestTask(ctx context.Context, req *pb.TaskRequest) (*pb.Task, error) {
	taskAssigned := "mapper"
	if req.WorkerId >= s.numFiles {
		taskAssigned = "reducer"
	}
	log.Printf("Master: Received task request from worker %d", req.WorkerId)
	return &pb.Task{Task: taskAssigned, NumReduce: s.numReduce}, nil
}

// ReportTaskCompletion handles task completion reports.
// If the status is "mapping_done", it increments a counter.
// When all mapper workers (i.e. workers with ID < numFiles)
// have reported mapping completion, it signals via mappingDoneCh.
func (s *server) ReportTaskCompletion(ctx context.Context, req *pb.ReportTaskCompletionRequest) (*pb.ReportTaskCompletionResponse, error) {
	log.Printf("Master: Received task completion from worker %d with status: %s", req.WorkerId, req.Status)
	if req.Status == "mapping_done" {
		s.mappingDoneMu.Lock()
		s.mappingDoneCount++
		if s.mappingDoneCount == s.numFiles {
			// All mappers have finished mapping.
			s.mappingDoneMu.Unlock()
			s.mappingDoneCh <- struct{}{}
		} else {
			s.mappingDoneMu.Unlock()
		}
	}
	return &pb.ReportTaskCompletionResponse{Message: "Task reported"}, nil
}

func main() {
	numReducers := flag.Int("r", 1, "number of reducers")
	numFiles := flag.Int("n", 1, "number of input files")
	flag.Parse()

	// Phase 1: Mapper workers have IDs 0 to numFiles-1.
	log.Printf("Master: Will spawn %d mapper worker(s)", *numFiles)
	// Extra reducer workers will be spawned later if needed.
	extraReducers := 0
	if *numReducers > *numFiles {
		extraReducers = *numReducers - *numFiles
		log.Printf("Master: Will spawn additional %d reducer worker(s) after mapping", extraReducers)
	} else {
		log.Println("Master: No additional reducer workers to spawn.")
	}

	// Create a server instance with a channel for mapping completion.
	srv := &server{
		numFiles:      int32(*numFiles),
		numReduce:     int32(*numReducers),
		mappingDoneCh: make(chan struct{}),
	}
	// Start gRPC server.
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Master: failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterMapReduceServiceServer(grpcServer, srv)

	// Start the gRPC server in a goroutine.
	go func() {
		log.Println("Master: gRPC server listening on :50051")
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Master: failed to serve: %v", err)
		}
	}()

	// Phase 1: Spawn mapper workers.
	var wg sync.WaitGroup
	for i := 0; i < *numFiles; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cmd := exec.Command("go", "run", "./client/main.go", fmt.Sprintf("--worker_id=%d", id))
			cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				log.Printf("Master: failed to start mapper worker %d: %v", id, err)
				return
			}
			log.Printf("Master: Spawned mapper worker %d", id)
			// Wait for the mapper worker to finish its complete execution (mapping+reduction if it does both).
			cmd.Wait()
		}(i)
	}

	// Wait until all mapper workers have signaled mapping completion.
	log.Println("Master: Waiting for all mappers to complete mapping...")
	select {
	case <-srv.mappingDoneCh:
		log.Println("Master: All mappers have completed mapping.")
		// Proceed to spawn extra reducer workers.
	case <-time.After(60 * time.Second):
		log.Println("Master: Timeout waiting for mappers to complete mapping.")
	}

	// Phase 2: Spawn extra reducer workers, if any.
	if extraReducers > 0 {
		var wg2 sync.WaitGroup
		for i := *numFiles; i < *numReducers; i++ {
			wg2.Add(1)
			go func(id int) {
				defer wg2.Done()
				cmd := exec.Command("go", "run", "./client/main.go", fmt.Sprintf("--worker_id=%d", id))
				cmd.Stdout = os.Stdout
				cmd.Stderr = os.Stderr
				if err := cmd.Start(); err != nil {
					log.Printf("Master: failed to start reducer worker %d: %v", id, err)
					return
				}
				log.Printf("Master: Spawned reducer worker %d", id)
				cmd.Wait()
			}(i)
		}
		wg2.Wait()
		log.Println("Master: All additional reducer workers have completed their tasks.")
	}

	// Wait for mapper workers to finish (if not already finished).
	wg.Wait()
	log.Println("Master: All workers have completed their tasks.")
}
