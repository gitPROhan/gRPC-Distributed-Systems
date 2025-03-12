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
	// Load CA certificate
	caCert, err := os.ReadFile("certificates/ca.crt")
	if err != nil {
		log.Fatalf("Could not read CA certificate: %v", err)
	}

	caCertPool := x509.NewCertPool()
	if ok := caCertPool.AppendCertsFromPEM(caCert); !ok {
		log.Fatalf("Failed to add CA certificate")
	}

	// Create TLS credentials using the CA certificate pool
	creds := credentials.NewTLS(&tls.Config{
		RootCAs: caCertPool,
	})

	conn, err := grpc.Dial("localhost:50052", grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Fatalf("Failed to connect to gateway: %v", err)
	}
	defer conn.Close()

	client := pb.NewGatewayClient(conn)

	// Authenticate with the gateway
	authRes, err := client.Authenticate(context.Background(), &pb.AuthRequest{
		Username: "user1",
		Password: "password123",
	})
	if err != nil {
		log.Fatalf("Authentication failed: %v", err)
	}

	fmt.Println("Authentication:", authRes.Message)

	if authRes.Success {
		// Forward the payment request through the gateway
		paymentRes, err := client.ForwardPayment(context.Background(), &pb.PaymentRequest{
			AccountNumber: authRes.AccountNumber,
			Amount:        100.00,
		})
		if err != nil {
			log.Fatalf("Payment failed: %v", err)
		}
		fmt.Println("Payment:", paymentRes.Message)
	}
}
