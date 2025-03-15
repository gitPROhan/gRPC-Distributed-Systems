package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"

	pb "github.com/gitPROhan/P3/protofiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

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

	client := pb.NewGatewayClient(conn)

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

	fmt.Println("Authentication Successful:")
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
			res, err := client.TransferMoney(context.Background(), &pb.TransferRequest{
				FromAccount: authRes.AccountNumber,
				ToAccount:   recv_acno,
				Amount:      amount,
			})
			if err != nil {
				log.Printf("Failed to transfer money: %v", err)
			} else if !res.Success {
				fmt.Println(res.Message)
			} else {
				fmt.Println("Transfer successful")
			}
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
