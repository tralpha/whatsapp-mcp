package main

import (
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
)

func TestSentMessagesAreKeptForRetry(t *testing.T) {
	client := &whatsmeow.Client{}
	keepSentMessagesForRetry(client)
	if !client.UseRetryMessageStore {
		t.Fatal("sent messages stay in memory only, so a restart loses them")
	}
	if !client.PreRetryCallback(&events.Receipt{}, "ID", 1, nil) {
		t.Fatal("the logging callback cancelled the resend")
	}
}
