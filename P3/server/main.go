package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	pb "github.com/gitPROhan/P3/protofiles"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func LoggingInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	startTime := time.Now()
	log.Printf("Incoming request - Method: %s, Request: %v", info.FullMethod, req)
	resp, err := handler(ctx, req)
	duration := time.Since(startTime)
	if err != nil {
		log.Printf("Method: %s, Error: %v, Duration: %v", info.FullMethod, err, duration)
	} else {
		log.Printf("Method: %s, Response: %v, Duration: %v", info.FullMethod, resp, duration)
	}
	return resp, err
}

type bankServer struct {
	pb.UnimplementedBankServer
	accounts           map[string]float32
	accountLocks       map[string]*sync.Mutex
	bankname           string
	transaction_status map[string]string
}

func (s *bankServer) UpdateBalance(accountNumber string, newAmount float32) error {
	s.accounts[accountNumber] = newAmount
	err := s.saveAccountsToFile()
	if err != nil {
		return err
	}
	return nil
}

func (s *bankServer) saveAccountsToFile() error {
	filename := fmt.Sprintf("server/%s.json", s.bankname)
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()
	accountsData := make(map[string]float64)
	for k, v := range s.accounts {
		accountsData[k] = float64(v)
	}
	data, err := json.Marshal(accountsData)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	return err
}

func (s *bankServer) Prepare(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResponse, error) {
	log.Print("Prepare called")
	if s.transaction_status[req.TransactionId] == "done" {
		return &pb.TransferResponse{Success: true, Message: "Transaction was already done"}, nil
	}
	_, exists := s.accounts[req.ToAccount]
	if exists {
		s.accountLocks[req.ToAccount].Lock()
	}
	_, exists = s.accounts[req.FromAccount]
	if exists {
		s.accountLocks[req.FromAccount].Lock()
		if s.accounts[req.FromAccount] < req.Amount {
			return &pb.TransferResponse{Success: false, Message: "Insufficient Balance"}, nil
		}
	}
	return &pb.TransferResponse{Success: true}, nil
}

func (s *bankServer) Commit(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResponse, error) {
	amount := req.Amount
	_, exists := s.accounts[req.FromAccount]
	if exists {
		s.UpdateBalance(req.FromAccount, s.accounts[req.FromAccount]-amount)
		s.accountLocks[req.FromAccount].Unlock()
		log.Print("Sender unlocked")
	}
	_, exists = s.accounts[req.ToAccount]
	if exists {
		s.UpdateBalance(req.ToAccount, s.accounts[req.ToAccount]+amount)
		s.accountLocks[req.ToAccount].Unlock()
		log.Print("Receiver unlocked")
	}
	s.transaction_status[req.TransactionId] = "done"
	return &pb.TransferResponse{Success: true}, nil
}

func (s *bankServer) Rollback(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResponse, error) {
	_, exists := s.accounts[req.FromAccount]
	if exists {
		s.accountLocks[req.FromAccount].Unlock()
	}
	_, exists = s.accounts[req.ToAccount]
	if exists {
		s.accountLocks[req.ToAccount].Unlock()
	}
	return &pb.TransferResponse{Success: true}, nil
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

	accountsData, err := loadBankData(fmt.Sprintf("server/%s.json", bankname))
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}
	accounts := make(map[string]float32)
	accountLocks := make(map[string]*sync.Mutex)
	transaction_status := make(map[string]string)
	for k, v := range accountsData {
		accounts[k] = float32(v)
		accountLocks[k] = &sync.Mutex{}
	}
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}
	creds, err := credentials.NewServerTLSFromFile("certificates/bank1.crt", "certificates/bank1.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}
	grpcServer := grpc.NewServer(grpc.Creds(creds), grpc.UnaryInterceptor(LoggingInterceptor))
	pb.RegisterBankServer(grpcServer, &bankServer{accounts: accounts, bankname: bankname, accountLocks: accountLocks, transaction_status: transaction_status})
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
