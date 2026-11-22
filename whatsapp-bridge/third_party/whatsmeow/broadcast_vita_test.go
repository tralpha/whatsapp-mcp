package whatsmeow

import (
	"context"
	"testing"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// A status reaction must reach only the poster and our own devices: with
// explicit recipients the privacy list is never consulted.
func TestStatusRecipientsOverride(t *testing.T) {
	own := types.JID{User: "237600000000", Server: types.DefaultUserServer}
	cli := &Client{Store: &store.Device{ID: &own}}
	StatusExtraExclude = func(context.Context) []types.JID { t.Fatal("privacy list consulted"); return nil }
	defer func() { StatusExtraExclude = nil }()
	poster := types.JID{User: "123456789012345", Server: types.HiddenUserServer}
	got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID, []types.JID{poster})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != poster || got[1] != own {
		t.Fatalf("got %v, want [poster, own]", got)
	}
	// Own JID already listed is not duplicated.
	got, _ = cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID, []types.JID{poster, own})
	if len(got) != 2 {
		t.Fatalf("got %v", got)
	}
}
