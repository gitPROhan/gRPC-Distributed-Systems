package main

import (
	"context"
	"flag"
	"log"
	"time"

	pb "github.com/gitPROhan/P2/protofiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	workerID := flag.String("worker_id", "0", "Worker ID")
	flag.Parse()

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Could not connect to Load Balancer")
	}
	defer conn.Close()
	client := pb.NewMapReduceServiceClient(conn)

	// Request a task.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &pb.RequestTaskRequest{WorkerId: *workerID}
	res, err := client.RequestTask(ctx, req)
	if err != nil {
		log.Fatalf("Worker %s: error requesting task: %v", *workerID, err)
	}
	log.Printf("Worker %s: Received task: %s", *workerID, res.Task)

	// Simulate task processing.
	time.Sleep(2 * time.Second)

	// Report task completion.
	reportReq := &pb.ReportTaskCompletionRequest{
		WorkerId: *workerID,
		Status:   "completed",
	}
	reportRes, err := client.ReportTaskCompletion(ctx, reportReq)
	if err != nil {
		log.Fatalf("Worker %s: error reporting completion: %v", *workerID, err)
	}
	log.Printf("Worker %s: Report response: %s", *workerID, reportRes.Message)
}
