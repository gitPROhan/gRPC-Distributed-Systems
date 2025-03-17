package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	pb "github.com/gitPROhan/P3/protofiles"
	"github.com/google/uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

var (
	pendingPayments []*pb.TransferRequest
	mu              sync.Mutex
	numAttempts     map[string]int
)

func tryTransfer(client pb.GatewayClient, req *pb.TransferRequest) {
	numAttempts[req.TransactionId] = 1

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := client.TransferMoney(ctx, req)
	if err != nil {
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

func queuePayment(req *pb.TransferRequest) {
	mu.Lock()
	defer mu.Unlock()
	pendingPayments = append(pendingPayments, req)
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

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)

			res, err := client.TransferMoney(ctx, req)
			cancel()
			if err != nil {
				if ctx.Err() == context.DeadlineExceeded {
					fmt.Printf("Retry timed out for Transaction ID %s: Payment queued again.\n", req.TransactionId)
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

	conn, err := grpc.NewClient("localhost:50052", grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Fatalf("Failed to connect to gateway: %v", err)
	}
	defer conn.Close()

	numAttempts = make(map[string]int)

	client := pb.NewGatewayClient(conn)

	go retryPendingPayments(client)

	var authRes *pb.AuthResponse
	for {
		var username, password string
		fmt.Print("Enter username: ")
		fmt.Scanln(&username)
		fmt.Print("Enter password: ")
		fmt.Scanln(&password)

		authRes, err = client.Authenticate(context.Background(), &pb.AuthRequest{
			Username: username,
			Password: password,
		})
		if err != nil {
			log.Printf("Authentication failed: %v", err)
		} else if !authRes.Success {
			log.Println("Authentication failed, invalid credentials.")
		} else {
			break
		}
	}

	fmt.Println("Authentication Successful")
	fmt.Println("Account number:", authRes.AccountNumber)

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
			res, err := client.BalanceRequest(context.Background(), &pb.AccountInfo{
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
