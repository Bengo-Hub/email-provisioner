package stalwart

import (
	"context"
	"fmt"
)

// DeliveryWebhookEvents are the events the delivery webhook subscribes to. Only permanent failures:
// notifications-api marks the matching delivery log row as bounced and stops mailing a dead address.
// Successful deliveries are deliberately not sent, they would be one call per email.
// v0.16 sends delivery.failed; v1.2 never does and sends delivery.dsn-perm-fail and
// delivery.rcpt-to-rejected instead (rehearsal 2, 2026-12-01), so all three are subscribed.
// notifications-api maildelivery.BounceEvents must list the same names.
var DeliveryWebhookEvents = []string{"delivery.failed", "delivery.dsn-perm-fail", "delivery.rcpt-to-rejected"}

// deliveryWebhookProps builds the x:WebHook properties for the delivery feedback webhook.
func deliveryWebhookProps(url, key string) map[string]any {
	events := make(map[string]any, len(DeliveryWebhookEvents))
	for _, e := range DeliveryWebhookEvents {
		events[e] = true
	}
	return map[string]any{
		"url":          url,
		"enable":       true,
		"eventsPolicy": "include",
		"events":       events,
		// Not lossy: Stalwart keeps a batch until the receiver answers (up to its discard window)
		// so a restart of notifications-api does not drop bounce events.
		"lossy":        false,
		"signatureKey": map[string]any{"@type": "Value", "secret": key},
		"httpAuth":     map[string]any{"@type": "Unauthenticated"},
	}
}

// UpsertDeliveryWebhook creates the delivery feedback webhook, or updates its signing key and event
// list when one already posts to the same url. It is the only place the shared signing key reaches
// Stalwart, called when a platform admin rotates the key in notifications-ui.
func (c *Client) UpsertDeliveryWebhook(ctx context.Context, url, key string) error {
	if url == "" || key == "" {
		return fmt.Errorf("upsert delivery webhook: url and key are required")
	}
	got, err := c.call(ctx, "x:WebHook/get", map[string]any{"ids": nil, "properties": []string{"url"}})
	if err != nil {
		return fmt.Errorf("list webhooks: %w", err)
	}
	existingID := ""
	list, _ := got["list"].([]any)
	for _, item := range list {
		m, _ := item.(map[string]any)
		if u, _ := m["url"].(string); u == url {
			existingID, _ = m["id"].(string)
			break
		}
	}

	props := deliveryWebhookProps(url, key)
	args := map[string]any{}
	if existingID == "" {
		args["create"] = map[string]any{"w1": props}
	} else {
		args["update"] = map[string]any{existingID: props}
	}
	res, err := c.call(ctx, "x:WebHook/set", args)
	if err != nil {
		return fmt.Errorf("save delivery webhook: %w", err)
	}
	if rejected, _ := res["notCreated"].(map[string]any); rejected["w1"] != nil {
		return fmt.Errorf("delivery webhook rejected: %v", rejected["w1"])
	}
	if rejected, _ := res["notUpdated"].(map[string]any); existingID != "" && rejected[existingID] != nil {
		return fmt.Errorf("delivery webhook update rejected: %v", rejected[existingID])
	}
	return nil
}
