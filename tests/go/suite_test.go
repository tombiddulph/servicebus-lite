package gosdk_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
)

const (
	defaultAMQPConnectionString  = "Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
	defaultAdminConnectionString = "Endpoint=sb://127.0.0.1:15304;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
	queueName                    = "orders"
	topicName                    = "events"
	emptyWait                    = 1500 * time.Millisecond
)

func amqpConnectionString(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("SERVICEBUS_AMQP_CONNECTION_STRING")
	if raw == "" {
		raw = defaultAMQPConnectionString
	}
	if err := validateLocalEmulatorConnectionString(raw); err != nil {
		t.Fatalf("refusing AMQP connection string: %v", err)
	}
	return raw
}

func adminConnectionString(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("SERVICEBUS_ADMIN_CONNECTION_STRING")
	if raw == "" {
		raw = defaultAdminConnectionString
	}
	if err := validateLocalEmulatorConnectionString(raw); err != nil {
		t.Fatalf("refusing administration connection string: %v", err)
	}
	return raw
}

func validateLocalEmulatorConnectionString(raw string) error {
	values := map[string]string{}
	for _, part := range strings.Split(raw, ";") {
		if strings.TrimSpace(part) == "" {
			continue
		}
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			return fmt.Errorf("malformed connection string property %q", key)
		}
		values[strings.ToLower(strings.TrimSpace(key))] = strings.TrimSpace(value)
	}

	endpoint := values["endpoint"]
	if endpoint == "" {
		return errors.New("connection string is missing Endpoint")
	}

	emulator, err := strconv.ParseBool(values["usedevelopmentemulator"])
	if err != nil || !emulator {
		return errors.New("UseDevelopmentEmulator=true is required for plain TCP local transport")
	}

	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "sb" || parsed.Host == "" {
		return fmt.Errorf("invalid sb:// endpoint %q", endpoint)
	}

	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("endpoint %q has no host", endpoint)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("refusing non-loopback endpoint %q to avoid external connections", endpoint)
	}
	return nil
}

func newMessagingClient(t *testing.T) *azservicebus.Client {
	t.Helper()
	client, err := azservicebus.NewClientFromConnectionString(amqpConnectionString(t), &azservicebus.ClientOptions{
		RetryOptions: azservicebus.RetryOptions{
			MaxRetries:    2,
			RetryDelay:    100 * time.Millisecond,
			MaxRetryDelay: 500 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("create messaging client: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Close(ctx); err != nil {
			t.Logf("close messaging client: %v", err)
		}
	})
	return client
}

func newSender(t *testing.T, client *azservicebus.Client, entity string) *azservicebus.Sender {
	t.Helper()
	sender, err := client.NewSender(entity, nil)
	if err != nil {
		t.Fatalf("create sender for %s: %v", entity, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := sender.Close(ctx); err != nil {
			t.Logf("close sender for %s: %v", entity, err)
		}
	})
	return sender
}

func newReceiver(t *testing.T, client *azservicebus.Client, create func(*azservicebus.Client) (*azservicebus.Receiver, error), label string) *azservicebus.Receiver {
	t.Helper()
	receiver, err := create(client)
	if err != nil {
		t.Fatalf("create receiver for %s: %v", label, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := receiver.Close(ctx); err != nil {
			t.Logf("close receiver for %s: %v", label, err)
		}
	})
	return receiver
}

func queueReceiver(t *testing.T, client *azservicebus.Client, queue string, options *azservicebus.ReceiverOptions) *azservicebus.Receiver {
	t.Helper()
	return newReceiver(t, client, func(c *azservicebus.Client) (*azservicebus.Receiver, error) {
		return c.NewReceiverForQueue(queue, options)
	}, queue)
}

func subscriptionReceiver(t *testing.T, client *azservicebus.Client, topic, subscription string) *azservicebus.Receiver {
	t.Helper()
	return newReceiver(t, client, func(c *azservicebus.Client) (*azservicebus.Receiver, error) {
		return c.NewReceiverForSubscription(topic, subscription, nil)
	}, topic+"/"+subscription)
}

func sendBody(t *testing.T, ctx context.Context, sender *azservicebus.Sender, body string, properties map[string]any) string {
	t.Helper()
	messageID := fmt.Sprintf("go-sdk-%s-%d", body, time.Now().UnixNano())
	message := &azservicebus.Message{
		Body:                  []byte(body),
		MessageID:             &messageID,
		ApplicationProperties: properties,
	}
	if err := sender.SendMessage(ctx, message, nil); err != nil {
		t.Fatalf("send %q: %v", body, err)
	}
	return messageID
}

func receiveOne(t *testing.T, ctx context.Context, receiver *azservicebus.Receiver, label string) *azservicebus.ReceivedMessage {
	t.Helper()
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	messages, err := receiver.ReceiveMessages(callCtx, 1, nil)
	if err != nil {
		t.Fatalf("receive from %s: %v", label, err)
	}
	if len(messages) != 1 {
		t.Fatalf("receive from %s returned %d messages, want 1", label, len(messages))
	}
	return messages[0]
}

func assertEmptyReceiveTimesOut(t *testing.T, ctx context.Context, receiver *azservicebus.Receiver, label string) {
	t.Helper()
	callCtx, cancel := context.WithTimeout(ctx, emptyWait)
	defer cancel()
	start := time.Now()
	messages, err := receiver.ReceiveMessages(callCtx, 1, nil)
	elapsed := time.Since(start)
	if len(messages) != 0 {
		t.Fatalf("receive from %s returned %d messages on an empty entity", label, len(messages))
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("receive from empty %s returned %v, want context deadline exceeded", label, err)
	}
	if elapsed > emptyWait+3*time.Second {
		t.Fatalf("empty receive from %s took %s, want bounded by timeout", label, elapsed)
	}
}

func adminBaseURL(t *testing.T) string {
	t.Helper()
	raw := adminConnectionString(t)
	for _, part := range strings.Split(raw, ";") {
		key, value, ok := strings.Cut(part, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(key), "Endpoint") {
			continue
		}
		parsed, err := url.Parse(strings.TrimSpace(value))
		if err != nil || parsed.Host == "" {
			t.Fatalf("parse administration endpoint: %v", err)
		}
		return "http://" + parsed.Host
	}
	t.Fatal("administration connection string has no endpoint")
	return ""
}

func createIsolatedQueue(t *testing.T, name string) {
	t.Helper()
	baseURL := adminBaseURL(t)
	entry := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml">` +
		`<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>` +
		`</content></entry>`
	client := &http.Client{Timeout: 10 * time.Second}
	request, err := http.NewRequest(http.MethodPut, baseURL+"/"+url.PathEscape(name), strings.NewReader(entry))
	if err != nil {
		t.Fatalf("create queue request: %v", err)
	}
	request.Header.Set("Content-Type", "application/atom+xml;type=entry")
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("create queue %s: %v", name, err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("create queue %s returned HTTP %d", name, response.StatusCode)
	}
	t.Cleanup(func() {
		deleteRequest, err := http.NewRequest(http.MethodDelete, baseURL+"/"+url.PathEscape(name), nil)
		if err != nil {
			t.Logf("delete queue request: %v", err)
			return
		}
		deleteResponse, err := client.Do(deleteRequest)
		if err != nil {
			t.Logf("delete queue %s: %v", name, err)
			return
		}
		deleteResponse.Body.Close()
		if deleteResponse.StatusCode != http.StatusOK && deleteResponse.StatusCode != http.StatusNotFound {
			t.Logf("delete queue %s returned HTTP %d", name, deleteResponse.StatusCode)
		}
	})
}

func requireString(t *testing.T, value *string, label string) string {
	t.Helper()
	if value == nil || *value == "" {
		t.Fatalf("%s is missing", label)
	}
	return *value
}

func requireInt64(t *testing.T, value *int64, label string) int64 {
	t.Helper()
	if value == nil {
		t.Fatalf("%s is missing", label)
	}
	return *value
}

func TestQueueSendPeekReceiveRedeliverCompleteAndDeadLetter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	client := newMessagingClient(t)
	sender := newSender(t, client, queueName)
	receiver := queueReceiver(t, client, queueName, nil)
	deadLetters := queueReceiver(t, client, queueName, &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter})

	body := fmt.Sprintf("go-sdk-queue-%d", time.Now().UnixNano())
	messageID := sendBody(t, ctx, sender, body, map[string]any{"scenario": "queue-lifecycle"})

	peeked, err := receiver.PeekMessages(ctx, 1, nil)
	if err != nil {
		t.Fatalf("peek %s: %v", queueName, err)
	}
	if len(peeked) != 1 {
		t.Fatalf("peek returned %d messages, want 1", len(peeked))
	}
	if string(peeked[0].Body) != body || peeked[0].MessageID != messageID {
		t.Fatalf("peeked message does not match sent message")
	}
	peekedSequence := requireInt64(t, peeked[0].SequenceNumber, "peeked sequence number")

	first := receiveOne(t, ctx, receiver, queueName)
	if string(first.Body) != body || first.MessageID != messageID {
		t.Fatalf("received message does not match sent message")
	}
	if sequence := requireInt64(t, first.SequenceNumber, "received sequence number"); sequence != peekedSequence {
		t.Fatalf("received sequence number %d does not match peeked sequence number %d", sequence, peekedSequence)
	}
	if first.DeliveryCount != 1 {
		t.Fatalf("first delivery count = %d, want 1", first.DeliveryCount)
	}
	if first.LockToken == [16]byte{} {
		t.Fatal("first delivery has an empty lock token")
	}
	if first.LockedUntil == nil || !first.LockedUntil.After(time.Now()) {
		t.Fatalf("first delivery has invalid LockedUntil %v", first.LockedUntil)
	}
	if err := receiver.AbandonMessage(ctx, first, nil); err != nil {
		t.Fatalf("abandon message: %v", err)
	}

	second := receiveOne(t, ctx, receiver, queueName)
	if string(second.Body) != body || second.MessageID != messageID {
		t.Fatalf("redelivered message does not match abandoned message")
	}
	if sequence := requireInt64(t, second.SequenceNumber, "redelivered sequence number"); sequence != peekedSequence {
		t.Fatalf("redelivered sequence number %d, want %d", sequence, peekedSequence)
	}
	if second.DeliveryCount != first.DeliveryCount+1 {
		t.Fatalf("redelivered delivery count = %d, want %d", second.DeliveryCount, first.DeliveryCount+1)
	}
	if second.LockToken == first.LockToken {
		t.Fatal("redelivery reused the previous lock token")
	}

	reason := "invalid"
	description := "go sdk smoke dead letter"
	if err := receiver.DeadLetterMessage(ctx, second, &azservicebus.DeadLetterOptions{
		Reason:           &reason,
		ErrorDescription: &description,
	}); err != nil {
		t.Fatalf("dead-letter message: %v", err)
	}

	dead := receiveOne(t, ctx, deadLetters, queueName+"/$DeadLetterQueue")
	if string(dead.Body) != body || dead.MessageID != messageID {
		t.Fatalf("dead-lettered message does not match sent message")
	}
	if requireString(t, dead.DeadLetterReason, "dead-letter reason") != reason ||
		requireString(t, dead.DeadLetterErrorDescription, "dead-letter description") != description {
		t.Fatal("dead-letter metadata was not preserved")
	}
	if err := deadLetters.CompleteMessage(ctx, dead, nil); err != nil {
		t.Fatalf("complete dead-letter message: %v", err)
	}

	assertEmptyReceiveTimesOut(t, ctx, receiver, queueName)
	assertEmptyReceiveTimesOut(t, ctx, deadLetters, queueName+"/$DeadLetterQueue")

	completeBody := fmt.Sprintf("go-sdk-complete-%d", time.Now().UnixNano())
	completeID := sendBody(t, ctx, sender, completeBody, map[string]any{"scenario": "queue-complete"})
	completed := receiveOne(t, ctx, receiver, queueName)
	if string(completed.Body) != completeBody || completed.MessageID != completeID {
		t.Fatalf("complete scenario received an unexpected message")
	}
	if err := receiver.CompleteMessage(ctx, completed, nil); err != nil {
		t.Fatalf("complete message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, receiver, queueName)
}

func TestRoutedSubscriptionFilterAndAction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	client := newMessagingClient(t)
	sender := newSender(t, client, topicName)
	all := subscriptionReceiver(t, client, topicName, "all")
	west := subscriptionReceiver(t, client, topicName, "west")

	eastBody := fmt.Sprintf("go-sdk-east-%d", time.Now().UnixNano())
	westBody := fmt.Sprintf("go-sdk-west-%d", time.Now().UnixNano())
	sendBody(t, ctx, sender, eastBody, map[string]any{"region": "east"})
	sendBody(t, ctx, sender, westBody, map[string]any{"region": "west"})

	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		message := receiveOne(t, ctx, all, topicName+"/all")
		body := string(message.Body)
		if body != eastBody && body != westBody {
			t.Fatalf("all subscription received unexpected body %q", body)
		}
		if _, ok := message.ApplicationProperties["routed"]; ok {
			t.Fatalf("all subscription message was mutated with routed property")
		}
		seen[body] = true
		if err := all.CompleteMessage(ctx, message, nil); err != nil {
			t.Fatalf("complete all subscription message: %v", err)
		}
	}
	if !seen[eastBody] || !seen[westBody] {
		t.Fatalf("all subscription did not receive both routed messages: %v", seen)
	}

	routed := receiveOne(t, ctx, west, topicName+"/west")
	if string(routed.Body) != westBody {
		t.Fatalf("west subscription received body %q, want west message", string(routed.Body))
	}
	if routed.ApplicationProperties["region"] != "west" {
		t.Fatalf("west subscription region = %v, want west", routed.ApplicationProperties["region"])
	}
	if routed.ApplicationProperties["routed"] != "yes" {
		t.Fatalf("west subscription routed = %v, want yes", routed.ApplicationProperties["routed"])
	}
	if err := west.CompleteMessage(ctx, routed, nil); err != nil {
		t.Fatalf("complete west subscription message: %v", err)
	}

	assertEmptyReceiveTimesOut(t, ctx, all, topicName+"/all")
	assertEmptyReceiveTimesOut(t, ctx, west, topicName+"/west")
}

func TestMissingEntitiesFailWithBoundedNotFoundErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client := newMessagingClient(t)
	missingQueue := fmt.Sprintf("go-sdk-missing-%d", time.Now().UnixNano())
	queue := queueReceiver(t, client, missingQueue, nil)

	callCtx, callCancel := context.WithTimeout(ctx, 8*time.Second)
	messages, err := queue.ReceiveMessages(callCtx, 1, nil)
	callCancel()
	if len(messages) != 0 {
		t.Fatalf("missing queue returned %d messages", len(messages))
	}
	if err == nil {
		t.Fatal("missing queue receive succeeded")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("missing queue receive waited for the timeout instead of failing as not found")
	}
	if !isNotFoundError(err) {
		t.Fatalf("missing queue receive returned %T %v, want azservicebus.CodeNotFound", err, err)
	}

	sender := newSender(t, client, missingQueue)
	sendCtx, sendCancel := context.WithTimeout(ctx, 8*time.Second)
	err = sender.SendMessage(sendCtx, &azservicebus.Message{Body: []byte("missing")}, nil)
	sendCancel()
	if err == nil {
		t.Fatal("missing queue send succeeded")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("missing queue send waited for the timeout instead of failing as not found")
	}
	if !isNotFoundError(err) {
		t.Fatalf("missing queue send returned %T %v, want azservicebus.CodeNotFound", err, err)
	}

	missingSubscription := subscriptionReceiver(t, client, topicName, missingQueue)
	callCtx, callCancel = context.WithTimeout(ctx, 8*time.Second)
	messages, err = missingSubscription.ReceiveMessages(callCtx, 1, nil)
	callCancel()
	if len(messages) != 0 {
		t.Fatalf("missing subscription returned %d messages", len(messages))
	}
	if err == nil {
		t.Fatal("missing subscription receive succeeded")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("missing subscription receive waited for the timeout instead of failing as not found")
	}
	if !isNotFoundError(err) {
		t.Fatalf("missing subscription receive returned %T %v, want azservicebus.CodeNotFound", err, err)
	}
}

func isNotFoundError(err error) bool {
	var serviceBusErr *azservicebus.Error
	return errors.As(err, &serviceBusErr) && serviceBusErr.Code == azservicebus.CodeNotFound
}

func TestIsolatedQueueAbandonDeadLetterAndDeferred(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	name := fmt.Sprintf("go-sdk-isolated-%d", time.Now().UnixNano())
	createIsolatedQueue(t, name)
	client := newMessagingClient(t)
	sender := newSender(t, client, name)
	receiver := queueReceiver(t, client, name, nil)
	deadLetters := queueReceiver(t, client, name, &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter})

	// Abandon and redelivery: delivery counts are 1-based in azservicebus.
	body := fmt.Sprintf("go-sdk-abandon-%d", time.Now().UnixNano())
	messageID := sendBody(t, ctx, sender, body, map[string]any{"scenario": "isolated-abandon"})
	first := receiveOne(t, ctx, receiver, name)
	if string(first.Body) != body || first.MessageID != messageID {
		t.Fatal("first delivery did not match the sent message")
	}
	if first.DeliveryCount != 1 {
		t.Fatalf("first DeliveryCount = %d, want 1", first.DeliveryCount)
	}
	sequence := requireInt64(t, first.SequenceNumber, "first sequence number")
	if err := receiver.AbandonMessage(ctx, first, nil); err != nil {
		t.Fatalf("abandon message: %v", err)
	}
	redelivered := receiveOne(t, ctx, receiver, name)
	if string(redelivered.Body) != body || redelivered.MessageID != messageID {
		t.Fatal("redelivered message did not match the sent message")
	}
	if redelivered.DeliveryCount != 2 {
		t.Fatalf("redelivered DeliveryCount = %d, want 2", redelivered.DeliveryCount)
	}
	if requireInt64(t, redelivered.SequenceNumber, "redelivered sequence number") != sequence {
		t.Fatal("redelivery changed the message sequence number")
	}
	if err := receiver.CompleteMessage(ctx, redelivered, nil); err != nil {
		t.Fatalf("complete redelivered message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, receiver, name)

	// Dead-letter metadata round-trip.
	dlqBody := fmt.Sprintf("go-sdk-dlq-%d", time.Now().UnixNano())
	dlqID := sendBody(t, ctx, sender, dlqBody, map[string]any{"scenario": "isolated-dlq"})
	toDeadLetter := receiveOne(t, ctx, receiver, name)
	reason := "GoSmoke"
	description := "dead-lettered by the Go compatibility smoke"
	if err := receiver.DeadLetterMessage(ctx, toDeadLetter, &azservicebus.DeadLetterOptions{
		Reason:           &reason,
		ErrorDescription: &description,
	}); err != nil {
		t.Fatalf("dead-letter message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, receiver, name)
	dead := receiveOne(t, ctx, deadLetters, name+"/$DeadLetterQueue")
	if string(dead.Body) != dlqBody || dead.MessageID != dlqID {
		t.Fatal("dead-lettered message did not match the sent message")
	}
	if requireString(t, dead.DeadLetterReason, "dead-letter reason") != reason ||
		requireString(t, dead.DeadLetterErrorDescription, "dead-letter description") != description {
		t.Fatal("dead-letter metadata was not preserved")
	}
	if err := deadLetters.CompleteMessage(ctx, dead, nil); err != nil {
		t.Fatalf("complete dead-letter message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, deadLetters, name+"/$DeadLetterQueue")

	// Deferred retrieval by sequence number and not-found after completion.
	deferBody := fmt.Sprintf("go-sdk-defer-%d", time.Now().UnixNano())
	deferID := sendBody(t, ctx, sender, deferBody, map[string]any{"scenario": "isolated-defer"})
	toDefer := receiveOne(t, ctx, receiver, name)
	deferSequence := requireInt64(t, toDefer.SequenceNumber, "deferred sequence number")
	if err := receiver.DeferMessage(ctx, toDefer, nil); err != nil {
		t.Fatalf("defer message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, receiver, name)

	deferredCtx, deferredCancel := context.WithTimeout(ctx, 10*time.Second)
	deferred, err := receiver.ReceiveDeferredMessages(deferredCtx, []int64{deferSequence}, nil)
	deferredCancel()
	if err != nil {
		t.Fatalf("receive deferred message: %v", err)
	}
	if len(deferred) != 1 {
		t.Fatalf("receive deferred returned %d messages, want 1", len(deferred))
	}
	resumed := deferred[0]
	if string(resumed.Body) != deferBody || resumed.MessageID != deferID {
		t.Fatal("deferred message did not match the sent message")
	}
	if requireInt64(t, resumed.SequenceNumber, "resumed sequence number") != deferSequence {
		t.Fatal("deferred message sequence number changed")
	}
	if resumed.State != azservicebus.MessageStateDeferred {
		t.Fatalf("deferred message state = %v, want MessageStateDeferred", resumed.State)
	}
	if err := receiver.CompleteMessage(ctx, resumed, nil); err != nil {
		t.Fatalf("complete deferred message: %v", err)
	}
	assertEmptyReceiveTimesOut(t, ctx, receiver, name)

	missingCtx, missingCancel := context.WithTimeout(ctx, 10*time.Second)
	missingDeferred, err := receiver.ReceiveDeferredMessages(missingCtx, []int64{deferSequence}, nil)
	missingCancel()
	if len(missingDeferred) != 0 {
		t.Fatalf("completed deferred sequence returned %d messages", len(missingDeferred))
	}
	if err == nil {
		t.Fatal("completed deferred sequence succeeded")
	}
	var serviceBusErr *azservicebus.Error
	if !errors.As(err, &serviceBusErr) || serviceBusErr.Code != azservicebus.CodeNotFound {
		t.Fatalf("completed deferred sequence returned %T %v, want azservicebus.CodeNotFound", err, err)
	}
}

func TestOfficialAdministrationClientDoesNotSupportEmulatorConfig(t *testing.T) {
	adminClient, err := admin.NewClientFromConnectionString(adminConnectionString(t), &admin.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Retry: policy.RetryOptions{
				MaxRetries: -1,
				TryTimeout: 3 * time.Second,
			},
		},
	})
	if err != nil {
		t.Fatalf("create administration client: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = adminClient.CreateQueue(ctx, fmt.Sprintf("go-sdk-admin-%d", time.Now().UnixNano()), nil)
	if err == nil {
		t.Fatal("administration unexpectedly succeeded; update the Go administration compatibility record")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("administration client timed out instead of reporting its HTTPS-only endpoint limitation")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "https") {
		t.Fatalf("administration client failed for an unexpected reason: %v", err)
	}
}

func TestConnectionStringGuardRejectsExternalOrNonEmulatorEndpoints(t *testing.T) {
	valid := []string{
		"Endpoint=sb://127.0.0.1:15674;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
		"Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
		"Endpoint=sb://[::1]:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
	}
	for _, connectionString := range valid {
		if err := validateLocalEmulatorConnectionString(connectionString); err != nil {
			t.Fatalf("loopback emulator connection string rejected: %v", err)
		}
	}

	invalid := []string{
		"Endpoint=sb://servicebus.example.test;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
		"Endpoint=sb://10.0.0.5:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
		"Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
		"Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=false;",
	}
	for _, connectionString := range invalid {
		if err := validateLocalEmulatorConnectionString(connectionString); err == nil {
			t.Fatalf("connection string was accepted but should be rejected: %s", connectionString)
		}
	}
}
