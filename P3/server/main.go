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
	accounts map[string]float32
	bankname string
}

func (s *bankServer) CheckBalance(ctx context.Context, req *pb.AccountInfo) (*pb.BalanceResponse, error) {
	balance, exists := s.accounts[req.AccountNumber]
	if !exists {
		return &pb.BalanceResponse{Success: false}, nil
	}
	return &pb.BalanceResponse{Success: true, Balance: balance}, nil
}

func loadBankData(filename string) (map[string]float64, error) {
	file, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	var accounts map[string]float64
	err = json.Unmarshal(file, &accounts)
	return accounts, err
}

func registerWithGateway(bankName string, port int) error {
	creds, err := credentials.NewClientTLSFromFile("certificates/gateway.crt", "")
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("localhost:50052", grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer conn.Close()
	gatewayClient := pb.NewGatewayClient(conn)
	_, err = gatewayClient.RegisterBankWithGateway(context.Background(), &pb.BankInfo{
		BankName: bankName,
		BankPort: int32(port),
	})
	return err
}

func main() {
	var bankname string
	for {
		fmt.Print("Enter bank name: ")
		fmt.Scanln(&bankname)
		filename := fmt.Sprintf("server/%s.json", bankname)
		if _, err := os.Stat(filename); os.IsNotExist(err) {
			fmt.Printf("Bank %s does not exist.\n", bankname)
		} else {
			break
		}
	}

	accountsData, err := loadBankData("server/bank1.json")
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}
	accounts := make(map[string]float32)
	for k, v := range accountsData {
		accounts[k] = float32(v)
	}
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}
	creds, err := credentials.NewServerTLSFromFile("certificates/bank1.crt", "certificates/bank1.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}
	grpcServer := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterBankServer(grpcServer, &bankServer{accounts: accounts, bankname: bankname})
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	assignedPort := listener.Addr().(*net.TCPAddr).Port
	log.Printf("Bank server is running on port %d...\n", assignedPort)

	err = registerWithGateway(bankname, assignedPort)
	if err != nil {
		log.Fatalf("Failed to register bank with gateway: %v", err)
	}
	grpcServer.Serve(listener)
}
