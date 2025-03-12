package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"os"

	pb "github.com/gitPROhan/P3/protofiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type bankServer struct {
	pb.UnimplementedBankServer
	accounts map[string]float64
}

// Load bank account data from a JSON file
func loadBankData(filename string) (map[string]float64, error) {
	file, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	var accounts map[string]float64
	err = json.Unmarshal(file, &accounts)
	if err != nil {
		return nil, err
	}
	return accounts, nil
}

// Process the payment if sufficient funds exist
func (b *bankServer) ProcessPayment(ctx context.Context, req *pb.BankPaymentRequest) (*pb.PaymentResponse, error) {
	if balance, exists := b.accounts[req.AccountNumber]; exists && balance >= req.Amount {
		b.accounts[req.AccountNumber] -= req.Amount
		return &pb.PaymentResponse{Success: true, Message: "Payment successful"}, nil
	}
	return &pb.PaymentResponse{Success: false, Message: "Insufficient funds"}, nil
}

func main() {
	accounts, err := loadBankData("server/bank1.json")
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}

	// Load bank server certificate and key from certificates directory
	creds, err := credentials.NewServerTLSFromFile("certificates/bank1.crt", "certificates/bank1.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterBankServer(grpcServer, &bankServer{accounts: accounts})

	listener, err := net.Listen("tcp", ":6001")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Println("Bank1 server is running on port 6001...")
	grpcServer.Serve(listener)
}
