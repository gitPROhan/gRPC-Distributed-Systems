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

type gatewayServer struct {
	pb.UnimplementedGatewayServer
	users map[string]User
	banks map[string]int32
}

type User struct {
	Password      string `json:"password"`
	AccountNumber string `json:"account_number"`
}

func loadUsers(filename string) (map[string]User, error) {
	file, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}

	var users map[string]User
	err = json.Unmarshal(file, &users)
	if err != nil {
		return nil, err
	}
	return users, nil
}

func (g *gatewayServer) Authenticate(ctx context.Context, req *pb.AuthRequest) (*pb.AuthResponse, error) {
	user, exists := g.users[req.Username]
	if !exists || user.Password != req.Password {
		return &pb.AuthResponse{Success: false}, nil
	}
	return &pb.AuthResponse{Success: true, AccountNumber: user.AccountNumber}, nil
}

func (g *gatewayServer) RegisterBankWithGateway(ctx context.Context, req *pb.BankInfo) (*pb.BankRegResponse, error) {
	g.banks[req.BankName] = req.BankPort
	return &pb.BankRegResponse{Success: true}, nil
}

func main() {
	users, err := loadUsers("gateway/users.json")
	if err != nil {
		log.Fatalf("Failed to load users: %v", err)
	}

	creds, err := credentials.NewServerTLSFromFile("certificates/gateway.crt", "certificates/gateway.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterGatewayServer(grpcServer, &gatewayServer{users: users, banks: make(map[string]int32)})

	listener, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Println("Gateway is running on port 50052...")
	grpcServer.Serve(listener)
}
