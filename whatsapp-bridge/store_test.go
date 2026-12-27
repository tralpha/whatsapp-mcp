package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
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
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waWeb"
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

// Every write path follows one rule: only the author's own message may change a
// stored row. One person arrives under several names, a bare LID or phone number
// when live and a full JID from history sync, and none may count as a stranger.
func TestOnlyTheAuthorChangesAStoredRow(t *testing.T) {
	store := testStore(t)
	const group, status, direct = "120@g.us", "status@broadcast", "777@lid"
	if _, err := store.db.Exec(`INSERT INTO whatsmeow_lid_map VALUES ('777','237600')`); err != nil {
		t.Fatal(err)
	}
	fail := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, c := range []struct {
		why, chat, first, then string
		mine, thenMine, want   bool
	}{
		{"group: a duplicate", group, "777", "777", false, false, true},
		{"group: LID then phone number", group, "777", "237600", false, false, true},
		{"group: phone number then LID", group, "237600", "777", false, false, true},
		{"group: history then live", group, "777@lid", "777", false, false, true},
		{"group: live then history, other address", group, "777", "237600@s.whatsapp.net", false, false, true},
		{"group: another device", group, "777:12@lid", "777", false, false, true},
		{"group: our own echo under our other address", group, "111", "222", true, true, true},
		{"group: another member", group, "777", "888", false, false, false},
		{"group: another member, full address", group, "777@lid", "888@lid", false, false, false},
		{"group: a member reusing our ID", group, "111", "777", true, false, false},
		{"group: unknown stored author", group, "", "777", false, false, false},
		{"group: the group stored as author", group, "120", "777", false, false, false},
		{"group: two unknown authors", group, "", "", false, false, false},
		{"status: a duplicate", status, "777", "237600", false, false, true},
		{"status: another author", status, "777", "888", false, false, false},
		{"status: unknown stored author", status, "", "777", false, false, false},
		{"status: somebody reusing our ID", status, "111", "777", true, false, false},
		{"direct: LID then phone number, not mapped yet", direct, "777", "999", false, false, true},
		{"direct: unknown stored author", direct, "", "777", false, false, true},
		{"direct: our own echo", direct, "111", "222", true, true, true},
		{"direct: a contact reusing our ID", direct, "111", "777", true, false, false},
	} {
		id := fmt.Sprintf("M%d", i)
		save := func(sender, text string, mine bool) bool {
			stored, err := store.StoreMessage(id, c.chat, sender, text, time.Now(), mine, "sticker", "sticker_1.was", "", nil, []byte("s"), nil, 0)
			fail(err)
			return stored
		}
		if !save(c.first, "first", c.mine) {
			t.Fatalf("%s: first delivery refused", c.why)
		}
		_, err := store.SetQuote(id, c.chat, c.then, c.thenMine, quote{ID: "Q", Text: "quoted"})
		fail(err)
		fail(store.SetThumbnail(id, c.chat, c.then, c.thenMine, testPNG(t)))
		fail(store.ApplyEdit(id, []string{c.chat}, "edited", time.Now(), c.thenMine, c.then))
		fail(store.MarkDeleted(id, []string{c.chat}, time.Now(), c.thenMine, c.then, false))
		var text string
		var quoted, still, gone bool
		read := func() {
			fail(store.db.QueryRow(`SELECT content, quoted_text IS NOT NULL, thumbnail IS NOT NULL, deleted_at IS NOT NULL
				FROM messages WHERE id=$1 AND chat_jid=$2`, id, c.chat).Scan(&text, &quoted, &still, &gone))
		}
		if read(); quoted != c.want || still != c.want || gone != c.want || (text == "edited") != c.want {
			t.Errorf("%s: quote=%v still=%v edited=%v deleted=%v, want all %v", c.why, quoted, still, text == "edited", gone, c.want)
		}
		if got := save(c.then, "second", c.thenMine); got != c.want {
			t.Errorf("%s: stored=%v, want %v", c.why, got, c.want)
		}
		if read(); (text == "second") != c.want {
			t.Errorf("%s: row says %q", c.why, text)
		}
	}
	if stored, _ := store.StoreMessage("EMPTY", group, "777", "", time.Now(), false, "", "", "", nil, nil, nil, 0); stored {
		t.Error("an empty message counts as stored")
	}
}

// Postgres refuses NUL and broken UTF-8, and both are chosen by the sender.
func TestUnstorableTextIsCleaned(t *testing.T) {
	store := testStore(t)
	const chat = "777@lid"
	if stored, err := store.StoreMessage("N1", chat, "777", "a\x00b\xff", time.Now(), false, "document", "x\x00.pdf", "https://x.net/\x00", nil, nil, nil, 0); err != nil || !stored {
		t.Fatal(stored, err)
	}
	if _, err := store.SetQuote("N1", chat, "777", false, quote{ID: "Q\x00", Text: "q\x00"}); err != nil {
		t.Fatal(err)
	}
	if err := store.ApplyEdit("N1", []string{chat}, "c\x00d", time.Now(), false, "777"); err != nil {
		t.Fatal(err)
	}
	if err := store.StoreChat(chat, "n\x00", time.Now()); err != nil {
		t.Fatal(err)
	}
	var text, name, before string
	if err := store.db.QueryRow(`SELECT content, filename, original_content FROM messages WHERE id='N1'`).Scan(&text, &name, &before); err != nil ||
		text != "cd" || name != "x.pdf" || before != "ab\uFFFD" {
		t.Fatalf("%q %q %q %v", text, name, before, err)
	}
}

// Nothing a sender puts in a message may make storing it fail: a storage error
// must mean a database problem.
func TestSenderCannotForceAStorageError(t *testing.T) {
	store := testStore(t)
	const chat = "777@lid"
	noise := make([]byte, 3000) // Incompressible, so past what an index entry holds.
	_, _ = rand.Read(noise)
	odd := []byte{0, 0xff}
	for i, c := range []struct {
		id, text, name, link string
		size                 uint64
		stored               bool
		kept                 int64
	}{
		{"PLAIN", "a", "a.pdf", "u", 9, true, 9},
		{"LARGEST", "a", "a.pdf", "u", math.MaxInt64, true, math.MaxInt64},
		{"TOO-LARGE", "a", "a.pdf", "u", math.MaxInt64 + 1, true, 0},
		{"ODD-TEXT", "a\x00\xff", "\xff\x00", "\x00\xff", math.MaxUint64, true, 0},
		{"NUL\x00", "a", "", "", 0, false, 0},
		{"BAD\xff", "a", "", "", 0, false, 0},
		{hex.EncodeToString(noise), "a", "", "", 0, false, 0},
	} {
		stored, err := store.StoreMessage(c.id, chat, "777", c.text, time.Now(), false, "document", c.name, c.link, odd, odd, odd, c.size)
		if err != nil || stored != c.stored {
			t.Errorf("case %d: stored %v, error %v", i, stored, err)
			continue
		}
		var size int64
		if stored {
			if err := store.db.QueryRow(`SELECT file_length FROM messages WHERE id=$1`, c.id).Scan(&size); err != nil || size != c.kept {
				t.Errorf("case %d: file length %d, want %d, %v", i, size, c.kept, err)
			}
		}
	}
}

func TestHistoryAuthor(t *testing.T) {
	group, direct := types.NewJID("120", types.GroupServer), types.NewJID("777", types.HiddenUserServer)
	key := func(p string) *waCommon.MessageKey { return &waCommon.MessageKey{Participant: &p} }
	for _, c := range []struct {
		chat types.JID
		msg  *waWeb.WebMessageInfo
		want string
	}{
		{group, &waWeb.WebMessageInfo{Key: key("5@lid"), Participant: proto.String("6@lid")}, "5@lid"},
		{group, &waWeb.WebMessageInfo{Key: key(""), Participant: proto.String("6@lid")}, "6@lid"},
		{group, &waWeb.WebMessageInfo{}, ""}, // Unknown, never the group itself.
		{direct, &waWeb.WebMessageInfo{}, "777"},
	} {
		if got := historyAuthor(c.chat, c.msg); got != c.want {
			t.Errorf("%s: %q, want %q", c.chat, got, c.want)
		}
	}
}

// A refused message changes nothing and is not announced. When storing fails, a
// real message is still announced: a database problem must not silence it.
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
	id := "SAME"
	deliver := func(sender, text, quoted string) {
		t.Helper()
		handleMessage(client, store, &events.Message{
			Info: types.MessageInfo{ID: id, Timestamp: time.Now(),
				MessageSource: types.MessageSource{Chat: group, Sender: types.NewJID(sender, types.HiddenUserServer), IsGroup: true}},
			Message: &waProto.Message{ExtendedTextMessage: &waProto.ExtendedTextMessage{Text: proto.String(text),
				ContextInfo: &waProto.ContextInfo{StanzaID: proto.String(quoted), Participant: proto.String("5@lid"),
					QuotedMessage: &waProto.Message{Conversation: proto.String("quoted " + quoted)}}}},
		}, waLog.Noop, "vita", srv.URL, "")
	}
	var last WebhookPayload
	announced := func(want bool) {
		t.Helper()
		select {
		case last = <-hooks:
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
	id = "SAME\x00"
	deliver("888", "an ID no database takes", "Q2")
	announced(false)
	id = "SAME"

	if _, err := store.db.Exec(`ALTER TABLE messages RENAME TO away`); err != nil {
		t.Fatal(err)
	}
	deliver("777", "while the database is down", "Q1")
	announced(true)
	if last.quote.Text != "" {
		t.Fatal("a quote we could not check was passed on as if we had")
	}
}
