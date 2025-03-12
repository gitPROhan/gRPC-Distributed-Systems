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

type gatewayServer struct {
	pb.UnimplementedGatewayServer
	users map[string]User
}

type User struct {
	Password      string `json:"password"`
	AccountNumber string `json:"account_number"`
}

// Load users from JSON file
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
		return &pb.AuthResponse{Success: false, Message: "Invalid credentials"}, nil
	}
	return &pb.AuthResponse{Success: true, Message: "Authentication successful", AccountNumber: user.AccountNumber}, nil
}

func (g *gatewayServer) ForwardPayment(ctx context.Context, req *pb.PaymentRequest) (*pb.PaymentResponse, error) {
	// For this example, determine the bank server address based on the account number's first character.
	bankAddr := fmt.Sprintf("localhost:600%s", string(req.AccountNumber[0]))

	// Connect to the bank server (for simplicity, we use insecure here; in production, use TLS)
	conn, err := grpc.Dial(bankAddr, grpc.WithTransportCredentials(credentials.NewTLS(nil)))
	if err != nil {
		return &pb.PaymentResponse{Success: false, Message: "Failed to reach bank server"}, err
	}
	defer conn.Close()

	bankClient := pb.NewBankServerClient(conn)
	res, err := bankClient.ProcessPayment(ctx, &pb.BankPaymentRequest{
		AccountNumber: req.AccountNumber,
		Amount:        req.Amount,
	})

	return res, err
}

func main() {
	users, err := loadUsers("gateway/users.json")
	if err != nil {
		log.Fatalf("Failed to load users: %v", err)
	}

	// Load gateway certificate and key from certificates directory
	creds, err := credentials.NewServerTLSFromFile("certificates/gateway.crt", "certificates/gateway.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterGatewayServer(grpcServer, &gatewayServer{users: users})

	listener, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Println("Gateway is running on port 50052...")
	grpcServer.Serve(listener)
}
