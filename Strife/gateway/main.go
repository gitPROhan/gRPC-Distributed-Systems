package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	pb "github.com/gitPROhan/P3/protofiles"
	"github.com/google/uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func LoggingInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	duration := time.Since(start)

	log.Printf("Method: %s | Duration: %v | Error: %v", info.FullMethod, duration, err)
	return resp, err
}

func authInterceptor(
	ctx context.Context,
	req interface{},
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (interface{}, error) {
	log.Printf("Received gRPC request: %s", info.FullMethod)
	if strings.HasSuffix(info.FullMethod, "/Authenticate") {
		log.Println("Skipping authentication for Authenticate RPC")
		return handler(ctx, req)
	}
	if strings.Contains(info.FullMethod, "Bank") {
		log.Println("Skipping authentication for bank server communication")
		return handler(ctx, req)
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, fmt.Errorf("missing metadata")
	}
	token := md.Get("authorization")
	if len(token) == 0 {
		log.Println("Authorization token missing")
		return nil, fmt.Errorf("unauthenticated: missing token")
	}
	if _, exists := authTokens[token[0]]; !exists {
		log.Printf("Invalid token: %s", token[0])
		return nil, fmt.Errorf("unauthenticated: invalid token")
	}
	log.Println("Authentication successful")
	return handler(ctx, req)
}

const tokenFile = "gateway/auth_tokens.json"
const bankFile = "gateway/bank_ports.json"

var authTokens = make(map[string]string)

type gatewayServer struct {
	pb.UnimplementedGatewayServer
	users              map[string]User
	banks              map[string]int32
	transaction_status map[string]string
}

type User struct {
	Password      string `json:"password"`
	AccountNumber string `json:"account_number"`
	Bank          string `json:"bank"`
}

func loadAuthTokens() {
	file, err := os.ReadFile(tokenFile)
	if err != nil {
		if os.IsNotExist(err) {
			authTokens = make(map[string]string)
			return
		}
		log.Fatalf("Failed to load auth tokens: %v", err)
	}
	json.Unmarshal(file, &authTokens)
}

func loadBanks() (map[string]int32, error) {
	file, err := os.ReadFile(bankFile)
	if err != nil {
		if os.IsNotExist(err) {
			return make(map[string]int32), nil
		}
		return nil, fmt.Errorf("failed to read bank file: %v", err)
	}
	var banks map[string]int32
	err = json.Unmarshal(file, &banks)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal bank data: %v", err)
	}
	return banks, nil
}

func saveAuthTokens() error {
	file, err := os.Create(tokenFile)
	if err != nil {
		return fmt.Errorf("failed to create auth token file: %v", err)
	}
	defer file.Close()

	data, err := json.Marshal(authTokens)
	if err != nil {
		return fmt.Errorf("failed to marshal auth tokens: %v", err)
	}

	_, err = file.Write(data)
	if err != nil {
		return fmt.Errorf("failed to write auth tokens to file: %v", err)
	}

	return nil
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
	token := uuid.New().String()
	authTokens[token] = req.Username
	saveAuthTokens()
	return &pb.AuthResponse{Success: true, AccountNumber: user.AccountNumber, Token: token}, nil
}

func (g *gatewayServer) RegisterBankWithGateway(ctx context.Context, req *pb.BankInfo) (*pb.BankRegResponse, error) {
	g.banks[req.BankName] = req.BankPort
	file, _ := os.Create(bankFile)
	defer file.Close()
	data, _ := json.Marshal(g.banks)
	_, _ = file.Write(data)
	return &pb.BankRegResponse{Success: true}, nil
}

func (g *gatewayServer) TransferMoney(ctx context.Context, req *pb.TransferRequest) (*pb.TransferResponse, error) {
	senderBank := "not_found"
	receiverBank := "not_found"
	for _, user := range g.users {
		if user.AccountNumber == req.FromAccount {
			senderBank = user.Bank
		} else if user.AccountNumber == req.ToAccount {
			receiverBank = user.Bank
		}
	}
	if senderBank == "not_found" || receiverBank == "not_found" {
		return &pb.TransferResponse{Success: false, Message: "User or Bank not found"}, nil
	}

	senderPort := g.banks[senderBank]
	receiverPort := g.banks[receiverBank]

	creds, err := credentials.NewClientTLSFromFile("certificates/bank1.crt", "")
	if err != nil {
		log.Printf("Failed to load TLS credentials: %v", err)
		return &pb.TransferResponse{Success: false, Message: "Failed to load TLS credentials"}, nil
	}

	if g.transaction_status[req.TransactionId] == "done" {
		return &pb.TransferResponse{Success: false, Message: "Trasaction either pending or done"}, nil
	}
	g.transaction_status[req.TransactionId] = "done"

	if senderBank == receiverBank {
		senderConn, err := grpc.NewClient(
			net.JoinHostPort("localhost", fmt.Sprintf("%d", senderPort)),
			grpc.WithTransportCredentials(creds),
		)
		if err != nil {
			log.Printf("Failed to connect to bank: %v", err)
			return &pb.TransferResponse{Success: false, Message: "Failed to connect to bank"}, nil
		}
		defer senderConn.Close()

		senderClient := pb.NewBankClient(senderConn)

		timeoutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		senderResp, err := senderClient.Prepare(timeoutCtx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if err != nil {
			log.Printf("Error calling Prepare on sender bank: %v", err)
			return &pb.TransferResponse{Success: false, Message: "Error checking availability on sender bank"}, nil
		}
		if !senderResp.Success {
			_, err := senderClient.Rollback(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
			if err != nil {
				return &pb.TransferResponse{Success: false, Message: "Sender unable to rollback"}, nil
			}
			return &pb.TransferResponse{Success: false, Message: "Transaction not possible"}, nil
		}

		_, err = senderClient.Commit(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if err != nil {
			log.Printf("Error calling Commit on sender bank: %v", err)
			return &pb.TransferResponse{Success: false, Message: "Error finalizing transaction on sender bank"}, nil
		}

		return &pb.TransferResponse{Success: true}, nil
	}

	senderConn, err := grpc.NewClient(
		net.JoinHostPort("localhost", fmt.Sprintf("%d", senderPort)),
		grpc.WithTransportCredentials(creds),
	)
	if err != nil {
		log.Printf("Failed to connect to sender bank: %v", err)
		return &pb.TransferResponse{Success: false, Message: "Failed to connect to sender bank"}, nil
	}
	defer senderConn.Close()

	receiverConn, err := grpc.NewClient(
		net.JoinHostPort("localhost", fmt.Sprintf("%d", receiverPort)),
		grpc.WithTransportCredentials(creds),
	)
	if err != nil {
		log.Printf("Failed to connect to receiver bank: %v", err)
		return &pb.TransferResponse{Success: false, Message: "Failed to connect to receiver bank"}, nil
	}
	defer receiverConn.Close()

	senderClient := pb.NewBankClient(senderConn)
	receiverClient := pb.NewBankClient(receiverConn)

	timeoutCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	senderResp, err := senderClient.Prepare(timeoutCtx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
	if err != nil {
		log.Printf("Error calling Prepare on sender bank: %v", err)
		_, rollbackErr := senderClient.Rollback(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if rollbackErr != nil {
			return &pb.TransferResponse{Success: false, Message: "Sender unable to rollback after prepare error"}, nil
		}
		return &pb.TransferResponse{Success: false, Message: "Error checking availability on sender bank"}, nil
	}

	receiverResp, err := receiverClient.Prepare(timeoutCtx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
	if err != nil {
		log.Printf("Error calling Prepare on receiver bank: %v", err)
		_, rollbackErr := senderClient.Rollback(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if rollbackErr != nil {
			return &pb.TransferResponse{Success: false, Message: "Sender unable to rollback after receiver prepare error"}, nil
		}
		return &pb.TransferResponse{Success: false, Message: "Error checking availability on receiver bank"}, nil
	}

	if !senderResp.Success || !receiverResp.Success {
		_, err := senderClient.Rollback(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if err != nil {
			return &pb.TransferResponse{Success: false, Message: "Sender unable to rollback"}, nil
		}
		_, err = receiverClient.Rollback(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
		if err != nil {
			return &pb.TransferResponse{Success: false, Message: "Receiver unable to rollback"}, nil
		}
		return &pb.TransferResponse{Success: false, Message: "Unable to make transaction"}, nil
	}

	_, err = senderClient.Commit(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
	if err != nil {
		log.Printf("Error calling Commit on sender bank: %v", err)
		return &pb.TransferResponse{Success: false, Message: "Error finalizing transaction on sender bank"}, nil
	}
	log.Print("Sender has committed")

	_, err = receiverClient.Commit(ctx, &pb.TransferRequest{FromAccount: req.FromAccount, ToAccount: req.ToAccount, Amount: req.Amount, TransactionId: req.TransactionId})
	if err != nil {
		log.Printf("Error calling Commit on receiver bank: %v", err)
		return &pb.TransferResponse{Success: false, Message: "Error finalizing transaction on receiver bank"}, nil
	}
	log.Print("Receiver has committed")

	return &pb.TransferResponse{Success: true}, nil
}

func (g *gatewayServer) BalanceRequest(ctx context.Context, req *pb.AccountInfo) (*pb.BalanceResponse, error) {
	bank := "not_found"
	for _, user := range g.users {
		if user.AccountNumber == req.AccountNumber {
			bank = user.Bank
			break
		}
	}
	if bank == "not_found" {
		return &pb.BalanceResponse{Success: false}, nil
	}

	bankPort, exists := g.banks[bank]
	if !exists {
		return &pb.BalanceResponse{Success: false}, nil
	}

	creds, err := credentials.NewClientTLSFromFile("certificates/bank1.crt", "")
	if err != nil {
		log.Printf("Failed to load TLS credentials: %v", err)
		return &pb.BalanceResponse{Success: false}, nil
	}

	conn, err := grpc.NewClient(
		net.JoinHostPort("localhost", fmt.Sprintf("%d", bankPort)),
		grpc.WithTransportCredentials(creds),
	)
	if err != nil {
		log.Printf("Failed to connect to bank: %v", err)
		return &pb.BalanceResponse{Success: false}, nil
	}
	defer conn.Close()

	bankClient := pb.NewBankClient(conn)
	balanceResp, err := bankClient.CheckBalance(ctx, req)
	if err != nil {
		log.Printf("Error calling CheckBalance: %v", err)
		return &pb.BalanceResponse{Success: false}, nil
	}

	return balanceResp, nil
}

func main() {
	loadAuthTokens()
	banks, err := loadBanks()
	if err != nil {
		log.Fatalf("Failed to load bank data: %v", err)
	}
	users, err := loadUsers("gateway/users.json")
	if err != nil {
		log.Fatalf("Failed to load users: %v", err)
	}

	creds, err := credentials.NewServerTLSFromFile("certificates/gateway.crt", "certificates/gateway.key")
	if err != nil {
		log.Fatalf("Failed to load TLS keys: %v", err)
	}

	grpcServer := grpc.NewServer(grpc.Creds(creds), grpc.ChainUnaryInterceptor(authInterceptor, LoggingInterceptor))
	pb.RegisterGatewayServer(grpcServer, &gatewayServer{users: users, banks: banks, transaction_status: make(map[string]string)})

	listener, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	log.Println("Gateway is running on port 50052...")
	grpcServer.Serve(listener)
}
