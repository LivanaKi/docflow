package main

import (
	"context"
	"fmt"
	"log"
	"time"

	docflowv1 "github.com/LivanaKi/docflow/gen/docflow/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient(
		"localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	client := docflowv1.NewConversionServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	//response, err := client.GetConversion(ctx, &docflowv1.GetConversionRequest{
	//	Id: "136f6f9458feb7e63d805bdf375df5a4",
	//})
	//if err != nil {
	//	log.Fatal(err)
	//}
	//
	//fmt.Printf("Retrieved conversion:\n%+v\n", response)

	response, err := client.CreateConversion(ctx, &docflowv1.CreateConversionRequest{
		SourceUrl:      "https://example.com/document.docx",
		TargetFormat:   "pdf",
		IdempotencyKey: fmt.Sprintf("test-%d", time.Now().UnixNano()),
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Created conversion:\n%+v\n", response)
}
