package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	pb "github.com/gitPROhan/P3/protofiles"
	"github.com/google/uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

var (
	pendingPayments []*pb.TransferRequest
	mu              sync.Mutex
	numAttempts     map[string]int
	authToken       string
)

func newGatewayClient(authToken string, creds credentials.TransportCredentials) pb.GatewayClient {
	authInterceptor := grpc.WithUnaryInterceptor(func(
		ctx context.Context,
		method string,
		req, reply interface{},
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if authToken != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", authToken)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	})
	conn, err := grpc.NewClient("localhost:50052", grpc.WithTransportCredentials(creds), authInterceptor)
	if err != nil {
		log.Fatalf("Failed to connect to gateway: %v", err)
	}
	return pb.NewGatewayClient(conn)
}

func queuePayment(req *pb.TransferRequest) {
	mu.Lock()
	defer mu.Unlock()
	pendingPayments = append(pendingPayments, req)
}

func isOfflineError(err error) bool {
	if strings.Contains(err.Error(), "connection refused") ||
		strings.Contains(err.Error(), "no such host") ||
		strings.Contains(err.Error(), "network is unreachable") {
		return true
	}
	return false
}

func tryTransfer(client pb.GatewayClient, req *pb.TransferRequest) {
	numAttempts[req.TransactionId] = 0

	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", authToken)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	res, err := client.TransferMoney(ctx, req)
	if err != nil {
		if isOfflineError(err) {
			fmt.Println("Client offline: Payment queued for retry.")
			queuePayment(req)
			return
		}

		if ctx.Err() == context.DeadlineExceeded {
			fmt.Println("Request timed out: Payment queued for retry.")
			queuePayment(req)
			return
		}

		log.Printf("Failed to transfer money: %v", err)
		return
	}

	if !res.Success {
		fmt.Println(res.Message)
	} else {
		fmt.Println("Transfer successful, Transaction ID:", req.TransactionId)
	}
}

func retryPendingPayments(client pb.GatewayClient) {
	for {
		time.Sleep(5 * time.Second)

		mu.Lock()
		if len(pendingPayments) == 0 {
			mu.Unlock()
			continue
		}

		fmt.Println("Retrying pending payments...")
		var remainingPayments []*pb.TransferRequest

		for _, req := range pendingPayments {
			numAttempts[req.TransactionId] += 1

			ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", authToken)
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			res, err := client.TransferMoney(ctx, req)
			cancel()

			if err != nil {
				if isOfflineError(err) || ctx.Err() == context.DeadlineExceeded {
					fmt.Printf("Retry number %d failed for Transaction ID %s: Payment queued again.\n", numAttempts[req.TransactionId], req.TransactionId)
					if numAttempts[req.TransactionId] < 3 {
						remainingPayments = append(remainingPayments, req)
					}
					continue
				}
				fmt.Printf("Retry failed for Transaction ID %s: %v\n", req.TransactionId, err)
				continue
			}

			if !res.Success {
				fmt.Println(res.Message)
			} else {
				fmt.Println("Offline transfer successful, Transaction ID:", req.TransactionId)
			}
		}

		pendingPayments = remainingPayments
		mu.Unlock()
	}
}

func main() {
	caCert, err := os.ReadFile("certificates/ca.crt")
	if err != nil {
		log.Fatalf("Could not read CA certificate: %v", err)
	}

	caCertPool := x509.NewCertPool()
	if ok := caCertPool.AppendCertsFromPEM(caCert); !ok {
		log.Fatalf("Failed to add CA certificate")
	}

	creds := credentials.NewTLS(&tls.Config{
		RootCAs: caCertPool,
	})

	numAttempts = make(map[string]int)

	var authRes *pb.AuthResponse

	for {
		var username, password string
		fmt.Print("Enter username: ")
		fmt.Scanln(&username)
		fmt.Print("Enter password: ")
		fmt.Scanln(&password)

		client := newGatewayClient("", creds)
		authRes, err = client.Authenticate(context.Background(), &pb.AuthRequest{
			Username: username,
			Password: password,
		})
		if err != nil {
			log.Printf("Authentication failed: %v", err)
		} else if !authRes.Success {
			log.Println("Authentication failed, invalid credentials.")
		} else {
			authToken = authRes.Token
			break
		}
	}

	fmt.Println("Authentication Successful")
	fmt.Println("Account number:", authRes.AccountNumber)

	client := newGatewayClient(authToken, creds)
	go retryPendingPayments(client)

	for {
		var choice int
		fmt.Print("Enter 1 to transfer money, 2 to check bank balance, 3 to exit: ")
		fmt.Scanln(&choice)
		if choice == 1 {
			var recv_acno string
			fmt.Print("Enter receiver's account number: ")
			fmt.Scanln(&recv_acno)
			var amount float32
			fmt.Print("Enter amount to transfer: ")
			fmt.Scanln(&amount)

			transactionID := uuid.New().String()

			req := &pb.TransferRequest{
				TransactionId: transactionID,
				FromAccount:   authRes.AccountNumber,
				ToAccount:     recv_acno,
				Amount:        amount,
			}

			tryTransfer(client, req)

		} else if choice == 2 {
			ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", authToken)
			res, err := client.BalanceRequest(ctx, &pb.AccountInfo{
				AccountNumber: authRes.AccountNumber,
			})
			if err != nil {
				log.Printf("Failed to check balance: %v", err)
			} else if !res.Success {
				fmt.Println("Failed to check balance")
			} else {
				fmt.Println("Balance:", res.Balance)
			}
		} else if choice == 3 {
			break
		} else {
			fmt.Println("Invalid choice")
		}
	}
}
