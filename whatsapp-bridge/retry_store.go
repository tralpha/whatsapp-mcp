package main

import (
	"fmt"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// keepSentMessagesForRetry stores sent messages in the database, where whatsmeow
// keeps them for 7 days. Devices the sender's list misses receive a status they
// cannot decrypt and ask for a resend. The in-memory cache alone is wiped on
// every deploy, which left those contacts unable to open the status.
func keepSentMessagesForRetry(client *whatsmeow.Client) {
	client.UseRetryMessageStore = true
	client.PreRetryCallback = func(receipt *events.Receipt, id types.MessageID, retryCount int, _ *waE2E.Message) bool {
		fmt.Printf("[retry] resending %s/%s to %s (attempt %d)\n", receipt.Chat, id, receipt.Sender, retryCount)
		return true
	}
}
