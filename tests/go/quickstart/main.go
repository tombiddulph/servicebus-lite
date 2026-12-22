// Command quickstart sends, peeks, receives and completes one message through
// the official Azure Service Bus Go SDK against a local servicebus-lite broker.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

const defaultConnectionString = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "quickstart:", err)
		os.Exit(1)
	}
}

func run() error {
	connectionString := os.Getenv("SERVICEBUS_CONNECTION_STRING")
	if connectionString == "" {
		connectionString = defaultConnectionString
	}
	queue := os.Getenv("SERVICEBUS_QUEUE")
	if queue == "" {
		queue = "orders"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := azservicebus.NewClientFromConnectionString(connectionString, &azservicebus.ClientOptions{
		RetryOptions: azservicebus.RetryOptions{
			MaxRetries:    2,
			RetryDelay:    100 * time.Millisecond,
			MaxRetryDelay: time.Second,
		},
	})
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	defer client.Close(context.Background())

	sender, err := client.NewSender(queue, nil)
	if err != nil {
		return fmt.Errorf("create sender: %w", err)
	}
	defer sender.Close(context.Background())

	messageID := fmt.Sprintf("quickstart-%d", time.Now().UnixNano())
	body := fmt.Sprintf("hello from the Go quickstart %s", messageID)
	if err := sender.SendMessage(ctx, &azservicebus.Message{
		Body:                  []byte(body),
		MessageID:             &messageID,
		ApplicationProperties: map[string]any{"source": "go-quickstart"},
	}, nil); err != nil {
		return fmt.Errorf("send: %w", err)
	}

	receiver, err := client.NewReceiverForQueue(queue, nil)
	if err != nil {
		return fmt.Errorf("create receiver: %w", err)
	}
	defer receiver.Close(context.Background())

	peeked, err := receiver.PeekMessages(ctx, 1, nil)
	if err != nil {
		return fmt.Errorf("peek: %w", err)
	}
	if len(peeked) != 1 || string(peeked[0].Body) != body {
		return fmt.Errorf("peek did not return the sent message")
	}

	messages, err := receiver.ReceiveMessages(ctx, 1, nil)
	if err != nil {
		return fmt.Errorf("receive: %w", err)
	}
	if len(messages) != 1 {
		return fmt.Errorf("receive returned %d messages, want 1", len(messages))
	}
	message := messages[0]
	if string(message.Body) != body || message.MessageID != messageID {
		return fmt.Errorf("received message did not match the sent message")
	}
	if err := receiver.CompleteMessage(ctx, message, nil); err != nil {
		return fmt.Errorf("complete: %w", err)
	}

	fmt.Printf("received and completed %q on %s\n", body, queue)
	return nil
}
