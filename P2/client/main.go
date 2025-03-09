package main

import (
	"context"
	"flag"
	"log"
	"time"

	pb "github.com/gitPROhan/P2/protofiles"

	"google.golang.org/grpc"
)

func main() {
	workerID := flag.String("worker_id", "0", "Worker ID")
	flag.Parse()

	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		log.Fatalf("Worker %s: failed to connect: %v", *workerID, err)
	}
	defer conn.Close()
	client := pb.NewMapReduceServiceClient(conn)

	// Request a task.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &pb.RequestTaskRequest{Worker_id: *workerID}
	res, err := client.RequestTask(ctx, req)
	if err != nil {
		log.Fatalf("Worker %s: error requesting task: %v", *workerID, err)
	}
	log.Printf("Worker %s: Received task: %s", *workerID, res.Task)

	// Simulate task processing.
	time.Sleep(2 * time.Second)

	// Report task completion.
	reportReq := &pb.ReportTaskCompletionRequest{
		Worker_id: *workerID,
		Status:    "completed",
	}
	reportRes, err := client.ReportTaskCompletion(ctx, reportReq)
	if err != nil {
		log.Fatalf("Worker %s: error reporting completion: %v", *workerID, err)
	}
	log.Printf("Worker %s: Report response: %s", *workerID, reportRes.Message)
}
