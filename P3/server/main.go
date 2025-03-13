package main

import (
	"context"
	"encoding/json"
	"fmt"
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

// Load bank account data
func loadBankData(filename string) (map[string]float64, error) {
	file, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	var accounts map[string]float64
	err = json.Unmarshal(file, &accounts)
	return accounts, err
}

// 🔹 Function to Register the Bank with the Gateway Securely
func registerWithGateway(bankName string, port int) error {
	// Load the Gateway's TLS certificate
	creds, err := credentials.NewClientTLSFromFile("certificates/gateway.crt", "")
	if err != nil {
		return err
	}

	// Secure connection to Gateway
	conn, err := grpc.NewClient("localhost:50052", grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer conn.Close()

	// Create Gateway Client
	gatewayClient := pb.NewGatewayClient(conn)

	// Send the BankInfo to Register
	_, err = gatewayClient.RegisterBankWithGateway(context.Background(), &pb.BankInfo{
		BankName: bankName,
		BankPort: int32(port),
	})
	return err
}

func main() {
	accounts, err := loadBankData("server/bank1.json")
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}

	// Load TLS credentials
	creds, err := credentials.NewServerTLSFromFile("certificates/bank1.crt", "certificates/bank1.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterBankServer(grpcServer, &bankServer{accounts: accounts})

	// Start the bank server on a free port
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	assignedPort := listener.Addr().(*net.TCPAddr).Port
	log.Printf("Bank server is running on port %d...\n", assignedPort)

	var bankname string
	fmt.Print("Enter bank name: ")
	fmt.Scanln(&bankname)

	// 🔹 Register the bank with the gateway
	err = registerWithGateway(bankname, assignedPort)
	if err != nil {
		log.Fatalf("Failed to register bank with gateway: %v", err)
	}

	grpcServer.Serve(listener)
}
