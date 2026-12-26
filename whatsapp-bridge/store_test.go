package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// testStore is a fresh bridge schema in a disposable local database.
func testStore(t *testing.T) *MessageStore {
	t.Helper()
	dsn := os.Getenv("BRIDGE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set BRIDGE_TEST_PG_DSN to a disposable local PostgreSQL database")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/inbox_dev") {
		t.Fatal("this fixture requires a disposable local inbox_dev database")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := strings.ToLower(t.Name())
	if _, err := admin.Exec(`DROP SCHEMA IF EXISTS ` + schema + ` CASCADE; CREATE SCHEMA ` + schema + `;
		CREATE TABLE ` + schema + `.whatsmeow_chat_settings (chat_jid text, archived boolean);
		CREATE TABLE ` + schema + `.whatsmeow_lid_map (lid text PRIMARY KEY, pn text UNIQUE NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	query := target.Query()
	query.Set("search_path", schema)
	target.RawQuery = query.Encode()
	store, err := NewMessageStore(target.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

// One person arrives under several names: a bare LID or phone number when live,
// a full JID from history sync. None of these may count as a stranger.
func TestStoredRowKeepsItsAuthor(t *testing.T) {
	store := testStore(t)
	const group, direct = "120@g.us", "777@lid"
	if _, err := store.db.Exec(`INSERT INTO whatsmeow_lid_map VALUES ('777','237600')`); err != nil {
		t.Fatal(err)
	}
	save := func(id, chat, sender, text string, mine bool) bool {
		t.Helper()
		stored, err := store.StoreMessage(id, chat, sender, text, time.Now(), mine, "", "", "", nil, nil, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		return stored
	}
	for i, c := range []struct {
		why, chat, first, then string
		mine, thenMine, want   bool
	}{
		{"a duplicate", group, "777", "777", false, false, true},
		{"LID then phone number", group, "777", "237600", false, false, true},
		{"phone number then LID", group, "237600", "777", false, false, true},
		{"history then live", group, "777@lid", "777", false, false, true},
		{"live then history, other address", group, "777", "237600@s.whatsapp.net", false, false, true},
		{"another device", group, "777:12@lid", "777", false, false, true},
		{"history without a participant", group, "120", "777", false, false, true},
		{"unknown first sender", group, "", "777", false, false, true},
		{"unmapped forms in a direct chat", direct, "777", "999", false, false, true},
		{"our own echo under our other address", group, "111", "222", true, true, true},
		{"another member", group, "777", "888", false, false, false},
		{"another member, full address", group, "777@lid", "888@lid", false, false, false},
		{"another status author", "status@broadcast", "777", "888", false, false, false},
		{"a contact reusing our ID", direct, "111", "777", true, false, false},
		{"a member reusing our ID", group, "111", "777", true, false, false},
	} {
		id := "M" + string(rune('A'+i))
		if !save(id, c.chat, c.first, "first", c.mine) {
			t.Fatalf("%s: first delivery refused", c.why)
		}
		if got := save(id, c.chat, c.then, "second", c.thenMine); got != c.want {
			t.Errorf("%s: stored=%v, want %v", c.why, got, c.want)
		}
		var text string
		if err := store.db.QueryRow(`SELECT content FROM messages WHERE id=$1 AND chat_jid=$2`, id, c.chat).Scan(&text); err != nil || (text == "second") != c.want {
			t.Errorf("%s: row says %q %v", c.why, text, err)
		}
	}
	// An edit or a delete by the same person counts too, whichever form is stored.
	save("HISTORY", group, "777@lid", "before", false)
	for _, sender := range []string{"888", "237600"} {
		if err := store.ApplyEdit("HISTORY", group, "after", time.Now(), false, sender); err != nil {
			t.Fatal(err)
		}
		if err := store.MarkDeleted("HISTORY", group, time.Now(), false, sender, false); err != nil {
			t.Fatal(err)
		}
		var text string
		var gone bool
		if err := store.db.QueryRow(`SELECT content, deleted_at IS NOT NULL FROM messages WHERE id='HISTORY'`).Scan(&text, &gone); err != nil {
			t.Fatal(err)
		}
		if own := sender != "888"; (text == "after") != own || gone != own {
			t.Errorf("edit and delete by %s: %q deleted=%v", sender, text, gone)
		}
	}
	if save("EMPTY", group, "777", "", false) {
		t.Error("an empty message counts as stored")
	}
}

// A refused message must not touch the row's quote or still, nor be announced.
func TestRefusedMessageStopsBeforeTheWebhook(t *testing.T) {
	store := testStore(t)
	hooks := make(chan WebhookPayload, 9)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p WebhookPayload
		_ = json.NewDecoder(r.Body).Decode(&p)
		hooks <- p
	}))
	defer srv.Close()
	client := &whatsmeow.Client{}
	group := types.NewJID("120", types.GroupServer)
	if err := store.StoreChat(group.String(), "Fixture group", time.Now()); err != nil {
		t.Fatal(err)
	}
	deliver := func(sender, text, quoted string) {
		t.Helper()
		handleMessage(client, store, &events.Message{
			Info: types.MessageInfo{ID: "SAME", Timestamp: time.Now(),
				MessageSource: types.MessageSource{Chat: group, Sender: types.NewJID(sender, types.HiddenUserServer), IsGroup: true}},
			Message: &waProto.Message{ExtendedTextMessage: &waProto.ExtendedTextMessage{Text: proto.String(text),
				ContextInfo: &waProto.ContextInfo{StanzaID: proto.String(quoted), Participant: proto.String("5@lid"),
					QuotedMessage: &waProto.Message{Conversation: proto.String("quoted " + quoted)}}}},
		}, waLog.Noop, "vita", srv.URL, "")
	}
	announced := func(want bool) {
		t.Helper()
		select {
		case <-hooks:
			if !want {
				t.Fatal("a refused message was announced")
			}
		case <-time.After(400 * time.Millisecond):
			if want {
				t.Fatal("a real message lost its webhook")
			}
		}
	}
	quoted := func() (q string) {
		_ = store.db.QueryRowContext(context.Background(), `SELECT quoted_message_id FROM messages WHERE id='SAME'`).Scan(&q)
		return
	}
	deliver("777", "real", "Q1")
	announced(true)
	deliver("888", "forged", "Q2")
	announced(false)
	if quoted() != "Q1" {
		t.Fatal("the quote was replaced by", quoted())
	}
	deliver("777", "real", "Q1") // WhatsApp delivering it again.
	announced(true)
}
