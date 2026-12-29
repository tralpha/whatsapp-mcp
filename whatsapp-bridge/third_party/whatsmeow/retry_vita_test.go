package whatsmeow

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type memoryRetryBuffer struct {
	*store.NoopStore
	format string
	data   []byte
}

func (m *memoryRetryBuffer) AddOutgoingEvent(_ context.Context, _ types.JID, _ types.MessageID, format string, data []byte) error {
	m.format, m.data = format, data
	return nil
}

func (m *memoryRetryBuffer) GetOutgoingEvent(context.Context, types.JID, types.JID, types.MessageID) (string, []byte, error) {
	return m.format, m.data, nil
}

// A status sent before a restart must still be there when a device asks for it again.
func TestRetryFindsMessageAfterRestart(t *testing.T) {
	device := &store.Device{EventBuffer: &memoryRetryBuffer{}}
	start := func() *Client {
		cli := NewClient(device, nil)
		cli.UseRetryMessageStore = true
		return cli
	}
	ctx := context.Background()
	sent := &waE2E.Message{Conversation: proto.String("status")}
	if err := start().addRecentMessage(ctx, types.StatusBroadcastJID, "ID", sent, nil); err != nil {
		t.Fatal(err)
	}
	receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: types.StatusBroadcastJID}}
	got, err := start().getMessageForRetry(ctx, receipt, "ID")
	if err != nil {
		t.Fatal(err)
	}
	if got.wa.GetConversation() != "status" {
		t.Fatalf("got %v, want the sent status", got.wa)
	}
}
