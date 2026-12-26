package gosdk_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
)

func httpsAdminPort(t *testing.T) int {
	t.Helper()
	raw := os.Getenv("SERVICEBUSLITE_HTTPS_ADMIN_PORT")
	if raw == "" {
		t.Skip("set SERVICEBUSLITE_HTTPS_ADMIN_PORT and start the broker with HTTPS administration to run the HTTPS admin probe")
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port <= 0 || port > 65535 {
		t.Fatalf("invalid SERVICEBUSLITE_HTTPS_ADMIN_PORT %q", raw)
	}
	return port
}

func httpsAdminConnectionString(t *testing.T, host string, port int) string {
	t.Helper()
	if strings.EqualFold(host, "localhost") {
		// allowed loopback
	} else if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Fatalf("refusing non-loopback HTTPS administration host %q", host)
	}
	endpoint := host
	if port != 0 {
		endpoint = fmt.Sprintf("%s:%d", host, port)
	}
	// Deliberately omit UseDevelopmentEmulator: the administration client always uses HTTPS.
	return fmt.Sprintf("Endpoint=sb://%s;SharedAccessKeyName=RootManagedSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;", endpoint)
}

func newHTTPSAdminClient(t *testing.T, connectionString string) *admin.Client {
	t.Helper()
	client, err := admin.NewClientFromConnectionString(connectionString, &admin.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Retry: policy.RetryOptions{
				MaxRetries: 2,
				RetryDelay: 200 * time.Millisecond,
				MaxRetryDelay: time.Second,
				TryTimeout: 5 * time.Second,
			},
		},
	})
	if err != nil {
		t.Fatalf("create HTTPS administration client: %v", err)
	}
	return client
}

func TestOfficialAdministrationClientHTTPS(t *testing.T) {
	port := httpsAdminPort(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	host := os.Getenv("SERVICEBUSLITE_HTTPS_ADMIN_HOST")
	if host == "" {
		host = "127.0.0.1"
	}
	connectionString := httpsAdminConnectionString(t, host, port)
	client := newHTTPSAdminClient(t, connectionString)

	namespace, err := client.GetNamespaceProperties(ctx, nil)
	if err != nil {
		t.Fatalf("GetNamespaceProperties: %v", err)
	}
	if namespace.Name == "" {
		t.Fatal("GetNamespaceProperties returned an empty name")
	}
	if namespace.SKU == "" {
		t.Fatal("GetNamespaceProperties returned an empty SKU")
	}
	if namespace.CreatedTime.IsZero() || namespace.ModifiedTime.IsZero() {
		t.Fatalf("GetNamespaceProperties timestamps = created:%v modified:%v", namespace.CreatedTime, namespace.ModifiedTime)
	}

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	queueName := "https-queue-" + suffix
	topicName := "https-topic-" + suffix
	subscriptionName := "https-sub-" + suffix

	t.Run("queue CRUD list and runtime properties", func(t *testing.T) {
		created, err := client.CreateQueue(ctx, queueName, &admin.CreateQueueOptions{
			Properties: &admin.QueueProperties{
				MaxDeliveryCount:     ptrInt32(4),
				DefaultMessageTimeToLive: ptrString("PT4H"),
			},
		})
		if err != nil {
			t.Fatalf("CreateQueue (%s): %v", connectionString, err)
		}
		if created.QueueName != queueName || created.MaxDeliveryCount == nil || *created.MaxDeliveryCount != 4 {
			t.Fatalf("CreateQueue returned unexpected properties: %+v", created)
		}

		fetched, err := client.GetQueue(ctx, queueName, nil)
		if err != nil {
			t.Fatalf("GetQueue: %v", err)
		}
		if fetched == nil || fetched.QueueName != queueName {
			t.Fatalf("GetQueue returned %+v", fetched)
		}
		if fetched.DefaultMessageTimeToLive == nil || *fetched.DefaultMessageTimeToLive != "PT4H" {
			t.Fatalf("GetQueue DefaultMessageTimeToLive = %v, want PT4H", fetched.DefaultMessageTimeToLive)
		}

		pager := client.NewListQueuesPager(nil)
		found := false
		for pager.More() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListQueues: %v", err)
			}
			for _, item := range page.Queues {
				if item.QueueName == queueName {
					found = true
				}
			}
		}
		if !found {
			t.Fatalf("ListQueues did not include %s", queueName)
		}

		updated, err := client.UpdateQueue(ctx, queueName, admin.QueueProperties{
			MaxDeliveryCount:         ptrInt32(7),
			DefaultMessageTimeToLive: ptrString("PT4H"),
		}, nil)
		if err != nil {
			t.Fatalf("UpdateQueue: %v", err)
		}
		if updated.MaxDeliveryCount == nil || *updated.MaxDeliveryCount != 7 {
			t.Fatalf("UpdateQueue MaxDeliveryCount = %v, want 7", updated.MaxDeliveryCount)
		}

		runtime, err := client.GetQueueRuntimeProperties(ctx, queueName, nil)
		if err != nil {
			t.Fatalf("GetQueueRuntimeProperties: %v", err)
		}
		if runtime == nil || runtime.ActiveMessageCount != 0 || runtime.TotalMessageCount != 0 {
			t.Fatalf("GetQueueRuntimeProperties = %+v, want empty queue", runtime)
		}
		if runtime.CreatedAt.IsZero() {
			t.Fatal("GetQueueRuntimeProperties CreatedAt is zero")
		}

		runtimePager := client.NewListQueuesRuntimePropertiesPager(nil)
		runtimeFound := false
		for runtimePager.More() {
			page, err := runtimePager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListQueuesRuntimeProperties: %v", err)
			}
			for _, item := range page.QueueRuntimeProperties {
				if item.QueueName == queueName {
					runtimeFound = true
				}
			}
		}
		if !runtimeFound {
			t.Fatalf("ListQueuesRuntimeProperties did not include %s", queueName)
		}
	})

	if port == 443 {
		t.Run("portless endpoint uses HTTPS 443", func(t *testing.T) {
			portless := newHTTPSAdminClient(t, httpsAdminConnectionString(t, host, 0))
			fetched, err := portless.GetQueue(ctx, queueName, nil)
			if err != nil {
				t.Fatalf("GetQueue via portless endpoint: %v", err)
			}
			if fetched == nil || fetched.QueueName != queueName {
				t.Fatalf("GetQueue via portless endpoint returned %+v", fetched)
			}
		})
	}

	t.Run("topic subscription rules and runtime properties", func(t *testing.T) {
		createdTopic, err := client.CreateTopic(ctx, topicName, &admin.CreateTopicOptions{
			Properties: &admin.TopicProperties{
				DefaultMessageTimeToLive: ptrString("PT4H"),
				UserMetadata:             ptrString("go-https"),
			},
		})
		if err != nil {
			t.Fatalf("CreateTopic: %v", err)
		}
		if createdTopic.TopicName != topicName || createdTopic.UserMetadata == nil || *createdTopic.UserMetadata != "go-https" {
			t.Fatalf("CreateTopic returned unexpected properties: %+v", createdTopic)
		}

		fetchedTopic, err := client.GetTopic(ctx, topicName, nil)
		if err != nil {
			t.Fatalf("GetTopic: %v", err)
		}
		if fetchedTopic == nil || fetchedTopic.TopicName != topicName {
			t.Fatalf("GetTopic returned %+v", fetchedTopic)
		}

		topicPager := client.NewListTopicsPager(nil)
		topicFound := false
		for topicPager.More() {
			page, err := topicPager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListTopics: %v", err)
			}
			for _, item := range page.Topics {
				if item.TopicName == topicName {
					topicFound = true
				}
			}
		}
		if !topicFound {
			t.Fatalf("ListTopics did not include %s", topicName)
		}

		subscription, err := client.CreateSubscription(ctx, topicName, subscriptionName, &admin.CreateSubscriptionOptions{
			Properties: &admin.SubscriptionProperties{
				MaxDeliveryCount: ptrInt32(5),
			},
		})
		if err != nil {
			t.Fatalf("CreateSubscription: %v", err)
		}
		if subscription.SubscriptionName != subscriptionName || subscription.TopicName != topicName {
			t.Fatalf("CreateSubscription returned unexpected properties: %+v", subscription)
		}

		fetchedSubscription, err := client.GetSubscription(ctx, topicName, subscriptionName, nil)
		if err != nil {
			t.Fatalf("GetSubscription: %v", err)
		}
		if fetchedSubscription == nil || fetchedSubscription.MaxDeliveryCount == nil || *fetchedSubscription.MaxDeliveryCount != 5 {
			t.Fatalf("GetSubscription returned %+v", fetchedSubscription)
		}

		subscriptionPager := client.NewListSubscriptionsPager(topicName, nil)
		subscriptionFound := false
		for subscriptionPager.More() {
			page, err := subscriptionPager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListSubscriptions: %v", err)
			}
			for _, item := range page.Subscriptions {
				if item.SubscriptionName == subscriptionName {
					subscriptionFound = true
				}
			}
		}
		if !subscriptionFound {
			t.Fatalf("ListSubscriptions did not include %s", subscriptionName)
		}

		updatedSubscription, err := client.UpdateSubscription(ctx, topicName, subscriptionName, admin.SubscriptionProperties{
			MaxDeliveryCount: ptrInt32(6),
		}, nil)
		if err != nil {
			t.Fatalf("UpdateSubscription: %v", err)
		}
		if updatedSubscription.MaxDeliveryCount == nil || *updatedSubscription.MaxDeliveryCount != 6 {
			t.Fatalf("UpdateSubscription MaxDeliveryCount = %v, want 6", updatedSubscription.MaxDeliveryCount)
		}
		if _, err := client.DeleteRule(ctx, topicName, subscriptionName, "$Default", nil); err != nil {
			t.Fatalf("DeleteRule ($Default): %v", err)
		}

		subscriptionRuntime, err := client.GetSubscriptionRuntimeProperties(ctx, topicName, subscriptionName, nil)
		if err != nil {
			t.Fatalf("GetSubscriptionRuntimeProperties: %v", err)
		}
		if subscriptionRuntime == nil || subscriptionRuntime.ActiveMessageCount != 0 || subscriptionRuntime.TotalMessageCount != 0 {
			t.Fatalf("GetSubscriptionRuntimeProperties = %+v, want empty subscription", subscriptionRuntime)
		}
		if subscriptionRuntime.CreatedAt.IsZero() {
			t.Fatal("GetSubscriptionRuntimeProperties CreatedAt is zero")
		}

		subscriptionRuntimePager := client.NewListSubscriptionsRuntimePropertiesPager(topicName, nil)
		subscriptionRuntimeFound := false
		for subscriptionRuntimePager.More() {
			page, err := subscriptionRuntimePager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListSubscriptionsRuntimeProperties: %v", err)
			}
			for _, item := range page.SubscriptionRuntimeProperties {
				if item.SubscriptionName == subscriptionName {
					subscriptionRuntimeFound = true
				}
			}
		}
		if !subscriptionRuntimeFound {
			t.Fatalf("ListSubscriptionsRuntimeProperties did not include %s", subscriptionName)
		}

		sqlRuleName := "priority-" + suffix
		createdSQLRule, err := client.CreateRule(ctx, topicName, subscriptionName, &admin.CreateRuleOptions{
			Name:   ptrString(sqlRuleName),
			Filter: &admin.SQLFilter{Expression: "user.Priority >= 2"},
			Action: &admin.SQLAction{Expression: "SET user.Route = 'high'"},
		})
		if err != nil {
			t.Fatalf("CreateRule (SQL): %v", err)
		}
		if createdSQLRule.Name != sqlRuleName {
			t.Fatalf("CreateRule (SQL) name = %q, want %q", createdSQLRule.Name, sqlRuleName)
		}
		if filter, ok := createdSQLRule.Filter.(*admin.SQLFilter); !ok || filter.Expression != "user.Priority >= 2" {
			t.Fatalf("CreateRule (SQL) filter = %#v", createdSQLRule.Filter)
		}
		if action, ok := createdSQLRule.Action.(*admin.SQLAction); !ok || action.Expression != "SET user.Route = 'high'" {
			t.Fatalf("CreateRule (SQL) action = %#v", createdSQLRule.Action)
		}

		fetchedSQLRule, err := client.GetRule(ctx, topicName, subscriptionName, sqlRuleName, nil)
		if err != nil {
			t.Fatalf("GetRule (SQL): %v", err)
		}
		if fetchedSQLRule == nil {
			t.Fatal("GetRule (SQL) returned nil")
		}
		if filter, ok := fetchedSQLRule.Filter.(*admin.SQLFilter); !ok || filter.Expression != "user.Priority >= 2" {
			t.Fatalf("GetRule (SQL) filter = %#v", fetchedSQLRule.Filter)
		}

		correlationRuleName := "notice-" + suffix
		correlationFilter := &admin.CorrelationFilter{
			CorrelationID:         ptrString("corr-1"),
			Subject:               ptrString("notice"),
			ApplicationProperties: map[string]any{"region": "west", "urgent": true},
		}
		createdCorrelationRule, err := client.CreateRule(ctx, topicName, subscriptionName, &admin.CreateRuleOptions{
			Name:   ptrString(correlationRuleName),
			Filter: correlationFilter,
		})
		if err != nil {
			t.Fatalf("CreateRule (Correlation): %v", err)
		}
		if createdCorrelationRule.Name != correlationRuleName {
			t.Fatalf("CreateRule (Correlation) name = %q, want %q", createdCorrelationRule.Name, correlationRuleName)
		}
		fetchedCorrelationRule, err := client.GetRule(ctx, topicName, subscriptionName, correlationRuleName, nil)
		if err != nil {
			t.Fatalf("GetRule (Correlation): %v", err)
		}
		if fetchedCorrelationRule == nil {
			t.Fatal("GetRule (Correlation) returned nil")
		}
		correlation, ok := fetchedCorrelationRule.Filter.(*admin.CorrelationFilter)
		if !ok {
			t.Fatalf("GetRule (Correlation) filter = %#v", fetchedCorrelationRule.Filter)
		}
		if correlation.CorrelationID == nil || *correlation.CorrelationID != "corr-1" ||
			correlation.Subject == nil || *correlation.Subject != "notice" {
			t.Fatalf("GetRule (Correlation) returned %+v", correlation)
		}
		if correlation.ApplicationProperties["region"] != "west" || correlation.ApplicationProperties["urgent"] != true {
			t.Fatalf("GetRule (Correlation) application properties = %#v", correlation.ApplicationProperties)
		}

		rulesPager := client.NewListRulesPager(topicName, subscriptionName, nil)
		listedRules := map[string]admin.RuleProperties{}
		for rulesPager.More() {
			page, err := rulesPager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListRules: %v", err)
			}
			for _, rule := range page.Rules {
				listedRules[rule.Name] = rule
			}
		}
		if _, ok := listedRules[sqlRuleName]; !ok {
			t.Fatalf("ListRules did not include %s: %#v", sqlRuleName, listedRules)
		}
		if _, ok := listedRules[correlationRuleName]; !ok {
			t.Fatalf("ListRules did not include %s: %#v", correlationRuleName, listedRules)
		}

		updatedSQLRule, err := client.UpdateRule(ctx, topicName, subscriptionName, admin.RuleProperties{
			Name:   sqlRuleName,
			Filter: &admin.SQLFilter{Expression: "user.Priority >= 3"},
			Action: &admin.SQLAction{Expression: "SET user.Route = 'urgent'"},
		})
		if err != nil {
			t.Fatalf("UpdateRule (SQL): %v", err)
		}
		if filter, ok := updatedSQLRule.Filter.(*admin.SQLFilter); !ok || filter.Expression != "user.Priority >= 3" {
			t.Fatalf("UpdateRule (SQL) filter = %#v", updatedSQLRule.Filter)
		}

		topicRuntime, err := client.GetTopicRuntimeProperties(ctx, topicName, nil)
		if err != nil {
			t.Fatalf("GetTopicRuntimeProperties: %v", err)
		}
		if topicRuntime == nil || topicRuntime.SubscriptionCount != 1 {
			t.Fatalf("GetTopicRuntimeProperties = %+v, want 1 subscription", topicRuntime)
		}
		if topicRuntime.SQLFilterCount != 1 || topicRuntime.CorrelationFilterCount != 1 {
			t.Fatalf("topic filter counts = sql:%d correlation:%d, want 1/1",
				topicRuntime.SQLFilterCount, topicRuntime.CorrelationFilterCount)
		}
		if topicRuntime.CreatedAt.IsZero() {
			t.Fatal("GetTopicRuntimeProperties CreatedAt is zero")
		}

		topicRuntimePager := client.NewListTopicsRuntimePropertiesPager(nil)
		topicRuntimeFound := false
		for topicRuntimePager.More() {
			page, err := topicRuntimePager.NextPage(ctx)
			if err != nil {
				t.Fatalf("ListTopicsRuntimeProperties: %v", err)
			}
			for _, item := range page.TopicRuntimeProperties {
				if item.TopicName == topicName {
					topicRuntimeFound = true
				}
			}
		}
		if !topicRuntimeFound {
			t.Fatalf("ListTopicsRuntimeProperties did not include %s", topicName)
		}

		updatedTopic, err := client.UpdateTopic(ctx, topicName, admin.TopicProperties{
			DefaultMessageTimeToLive: ptrString("PT4H"),
			UserMetadata:             ptrString("go-https-updated"),
		}, nil)
		if err != nil {
			t.Fatalf("UpdateTopic: %v", err)
		}
		if updatedTopic.UserMetadata == nil || *updatedTopic.UserMetadata != "go-https-updated" {
			t.Fatalf("UpdateTopic UserMetadata = %v", updatedTopic.UserMetadata)
		}

		if _, err := client.DeleteRule(ctx, topicName, subscriptionName, correlationRuleName, nil); err != nil {
			t.Fatalf("DeleteRule (Correlation): %v", err)
		}
		if _, err := client.DeleteRule(ctx, topicName, subscriptionName, sqlRuleName, nil); err != nil {
			t.Fatalf("DeleteRule (SQL): %v", err)
		}
		if _, err := client.DeleteSubscription(ctx, topicName, subscriptionName, nil); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		if _, err := client.DeleteTopic(ctx, topicName, nil); err != nil {
			t.Fatalf("DeleteTopic: %v", err)
		}
	})

	t.Run("cleanup queue", func(t *testing.T) {
		if _, err := client.DeleteQueue(ctx, queueName, nil); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		fetched, err := client.GetQueue(ctx, queueName, nil)
		if err != nil {
			t.Fatalf("GetQueue after delete: %v", err)
		}
		if fetched != nil {
			t.Fatalf("GetQueue after delete returned %+v, want nil", fetched)
		}
	})
}

func ptrString(value string) *string { return &value }
func ptrInt32(value int32) *int32   { return &value }
