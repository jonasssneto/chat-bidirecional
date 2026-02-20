package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"main/chat"
	"os"
	"time"

	"google.golang.org/grpc"
)

func main() {
	connection, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}

	defer connection.Close()

	chatClient := chat.NewChatServiceClient(connection)

	stream, err := chatClient.Join(context.Background())
	if err != nil {
		log.Fatalf("Failed to join chat: %v", err)
	}

	fmt.Print("Enter your name: ")
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Scan()
	user := scanner.Text()

	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				log.Printf("Error receiving message: %v", err)
			}

			fmt.Printf("[%s] %s: %s\n", time.Unix(msg.Timestamp, 0).Format("15:04:05"), msg.User, msg.Text)
		}
	}()

	for scanner.Scan() {
		msg := &chat.Message{
			User:      user,
			Text:      scanner.Text(),
			Timestamp: time.Now().Unix(),
		}

		if err := stream.Send(msg); err != nil {
			log.Printf("Error sending message: %v", err)
		}
	}

}
