package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	pb "github.com/gitPROhan/P2/protofiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func hash(s string, r int) int {
	hashValue := 0
	power := 1
	prime := 37
	for _, ch := range s {
		hashValue = (hashValue + int(ch)*power) % r
		power = (power * prime) % r
	}
	return hashValue
}

func mapp(workerID int, numReduce int, taskType int32) error {
	inputFile := fmt.Sprintf("dataset/%d.txt", workerID)
	data, err := os.ReadFile(inputFile)
	if err != nil {
		return fmt.Errorf("failed to read file %s: %v", inputFile, err)
	}
	words := strings.Fields(string(data))
	filename := filepath.Base(inputFile)

	outputFiles := make([]*os.File, numReduce)
	for i := 0; i < numReduce; i++ {
		fileName := fmt.Sprintf("dataset/pairs_%d.txt", i)
		f, err := os.OpenFile(fileName, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return fmt.Errorf("failed to open file %s: %v", fileName, err)
		}
		outputFiles[i] = f
		defer f.Close()
	}

	for _, word := range words {
		idx := hash(word, numReduce)
		if taskType == 1 {
			_, err := fmt.Fprintf(outputFiles[idx], "%s %d\n", word, 1)
			if err != nil {
				return fmt.Errorf("failed to write to file pairs_%d: %v", idx, err)
			}
		} else if taskType == 2 {
			_, err := fmt.Fprintf(outputFiles[idx], "%s %s\n", word, filename)
			if err != nil {
				return fmt.Errorf("failed to write to file pairs_%d: %v", idx, err)
			}
		}
	}

	log.Printf("Worker %d: Completed mapping; processed %d words", workerID, len(words))
	return nil
}

func reduce(workerID int, taskType int32) error {
	inputFile := fmt.Sprintf("dataset/pairs_%d.txt", workerID)
	data, err := os.ReadFile(inputFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read file %s: %v", inputFile, err)
	}

	if taskType == 1 {
		wordCounts := make(map[string]int)
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) > 0 {
				word := parts[0]
				wordCounts[word]++
			}
		}

		outputFile := "dataset/out.txt"
		out, err := os.OpenFile(outputFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return fmt.Errorf("failed to open file %s: %v", outputFile, err)
		}
		defer out.Close()

		for word, count := range wordCounts {
			_, err := fmt.Fprintf(out, "%s %d\n", word, count)
			if err != nil {
				return fmt.Errorf("failed to write to output file: %v", err)
			}
		}
	} else if taskType == 2 {
		invertedIndex := make(map[string]map[string]struct{})
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				word := parts[0]
				filename := parts[1]
				_, exists := invertedIndex[word]
				if !exists {
					invertedIndex[word] = make(map[string]struct{})
				}
				invertedIndex[word][filename] = struct{}{}
			}
		}

		outputFile := "dataset/out.txt"
		out, err := os.OpenFile(outputFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
		if err != nil {
			return fmt.Errorf("failed to open file %s: %v", outputFile, err)
		}
		defer out.Close()

		for word, files := range invertedIndex {
			fileList := make([]string, 0, len(files))
			for file := range files {
				fileList = append(fileList, file)
			}
			_, err := fmt.Fprintf(out, "%s %s\n", word, strings.Join(fileList, ","))
			if err != nil {
				return fmt.Errorf("failed to write to output file: %v", err)
			}
		}
	}

	return nil
}

func main() {
	workerID := flag.Int("worker_id", 0, "Worker ID")
	flag.Parse()

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Could not connect to Master")
	}
	defer conn.Close()
	client := pb.NewMapReduceServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &pb.TaskRequest{WorkerId: int32(*workerID)}
	res, err := client.RequestTask(ctx, req)
	if err != nil {
		log.Fatalf("Worker %d: error requesting task: %v", *workerID, err)
	}
	numReduce := res.NumReduce

	log.Printf("Worker %d: Received task: %s", *workerID, res.Task)
	if res.Task == "mapper" {
		mapp(*workerID, int(numReduce), res.TaskType)
		reportReq := &pb.ReportTaskCompletionRequest{
			WorkerId: int32(*workerID),
			Status:   "mapping_done",
		}
		_, err := client.ReportTaskCompletion(ctx, reportReq)
		if err != nil {
			log.Fatalf("Worker %d: error reporting completion: %v", *workerID, err)
		}
	} else {
		reduce(*workerID, res.TaskType)
		reportReq := &pb.ReportTaskCompletionRequest{
			WorkerId: int32(*workerID),
			Status:   "completed",
		}
		_, err := client.ReportTaskCompletion(ctx, reportReq)
		if err != nil {
			log.Fatalf("Worker %d: error reporting completion: %v", *workerID, err)
		}
	}
}
