package main

import (
	"context"
	"crypto/rand"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	wastore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

type secrets struct {
	wastore.MsgSecretStore
	key []byte
}

func (s secrets) GetMessageSecret(_ context.Context, _, sender types.JID, _ types.MessageID) ([]byte, types.JID, error) {
	return s.key, sender, nil
}

// pair knows one contact, 237600 = 777@lid.
type pair struct{ wastore.LIDStore }

func (pair) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	if lid.User == "777" {
		return types.NewJID("237600", types.DefaultUserServer), nil
	}
	return types.EmptyJID, nil
}

func (pair) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	if pn.User == "237600" {
		return types.NewJID("777", types.HiddenUserServer), nil
	}
	return types.EmptyJID, nil
}

func fixtureClient(key []byte) *whatsmeow.Client {
	own := types.NewJID("237655", types.DefaultUserServer)
	return &whatsmeow.Client{Store: &wastore.Device{ID: &own, LID: types.NewJID("555", types.HiddenUserServer),
		MsgSecrets: secrets{key: key}, LIDs: pair{}}}
}

// WhatsApp sends an edit in a chat encrypted with the secret of the message it
// changes. Until December 2026 the bridge dropped those without a word.
func TestEncryptedEditChangesTheStoredMessage(t *testing.T) {
	store := testStore(t)
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	client := fixtureClient(key)
	them, me := types.NewJID("777", types.HiddenUserServer), types.NewJID("555", types.HiddenUserServer)
	group := types.NewJID("120", types.GroupServer)
	edit := func(chat, sender types.JID, id, text string, secret []byte) {
		plain, _ := proto.Marshal(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(), Key: &waCommon.MessageKey{ID: proto.String(id), FromMe: proto.Bool(true)},
			EditedMessage: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(text)}}}})
		iv := make([]byte, 12)
		_, _ = rand.Read(iv)
		payload, err := gcmutil.Encrypt(hkdfutil.SHA256(secret, nil, []byte(id+sender.String()+sender.String()+"Message Edit"), 32), iv, plain, nil)
		if err != nil {
			t.Fatal(err)
		}
		handleMessage(client, store, &events.Message{
			Info: types.MessageInfo{ID: "E" + id, Timestamp: time.Now(),
				MessageSource: types.MessageSource{Chat: chat, Sender: sender, IsFromMe: sender == me, IsGroup: chat == group}},
			Message: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				SecretEncType:    waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
				TargetMessageKey: &waCommon.MessageKey{ID: proto.String(id), FromMe: proto.Bool(true), RemoteJID: proto.String(chat.String())},
				EncIV:            iv, EncPayload: payload}},
		}, waLog.Noop, "vita", "", "")
	}
	for _, c := range []struct {
		name, id, stored, author string
		mine                     bool
		chat, editor             types.JID
		secret                   []byte
		want                     string
	}{
		{"a contact", "A", "777@lid", "777", false, them, them, key, "after"},
		{"a group member", "B", "120@g.us", "777", false, group, them, key, "after"},
		{"our phone, on a message the Inbox sent to the number", "C", "237600@s.whatsapp.net", "237655", true, them, me, key, "after"},
		{"another member's message", "D", "120@g.us", "888", false, group, them, key, "before"},
		{"an edit that does not decrypt", "F", "777@lid", "777", false, them, them, make([]byte, 32), "before"},
	} {
		if err := store.StoreChat(c.stored, "Fixture", time.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO messages(id,chat_jid,sender,content,timestamp,is_from_me) VALUES($1,$2,$3,'before',now(),$4)`,
			c.id, c.stored, c.author, c.mine); err != nil {
			t.Fatal(err)
		}
		edit(c.chat, c.editor, c.id, "after", c.secret)
		var content string
		var edited bool
		if err := store.db.QueryRow(`SELECT content, edited_at IS NOT NULL AND original_content='before' FROM messages WHERE id=$1`, c.id).Scan(&content, &edited); err != nil {
			t.Fatal(err)
		}
		if content != c.want || edited != (c.want == "after") {
			t.Errorf("%s: %q edited=%v, want %q", c.name, content, edited, c.want)
		}
	}
	var rows int
	if err := store.db.QueryRow(`SELECT count(*) FROM messages`).Scan(&rows); err != nil || rows != 5 {
		t.Fatal("an edit must not become a message", rows, err)
	}
}

// Edit and delete requests may name the chat by number while the row has the LID.
func TestOwnChangesReachTheRowUnderEitherAddress(t *testing.T) {
	store, client := testStore(t), fixtureClient(nil)
	for _, chat := range []string{"777@lid", "237600@s.whatsapp.net"} {
		if err := store.StoreChat(chat, "Fixture", time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	// The contact reuses our message id under the other address.
	if _, err := store.db.Exec(`INSERT INTO messages(id,chat_jid,sender,content,timestamp,is_from_me) VALUES
		('M','237600@s.whatsapp.net','777','theirs',now(),false), ('M','777@lid','555','before',now(),true)`); err != nil {
		t.Fatal(err)
	}
	chats := chatForms(client, types.NewJID("237600", types.DefaultUserServer))
	if mine, _, _, found, err := store.GetMessageMeta("M", chats); err != nil || !found || !mine {
		t.Fatal("our row not found by number", found, mine, err)
	}
	if err := store.ApplyEdit("M", chats, "after", time.Now(), true, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkDeleted("M", chats, time.Now(), true, "", false); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := store.db.QueryRow(`SELECT bool_and(CASE WHEN is_from_me THEN content='after' AND deleted_at IS NOT NULL
		ELSE content='theirs' AND deleted_at IS NULL END) FROM messages`).Scan(&ok); err != nil || !ok {
		t.Fatal("the stored row did not change", err)
	}
}

// The other phone shows the author of a quote by this address. A LID sent as a
// phone number is a number nobody has, so it showed bare digits.
func TestQuotedAuthorIsAnAddressTheOtherPhoneKnows(t *testing.T) {
	client := fixtureClient(nil)
	for sender, want := range map[string]string{
		"777":                      "777@lid",
		"237600":                   "777@lid",
		"237655":                   "555@lid", // Ourselves.
		"555":                      "555@lid",
		"15550001":                 "15550001@s.whatsapp.net",
		"777@lid":                  "777@lid",
		"237600:12@s.whatsapp.net": "777@lid",
	} {
		if got, err := authorJID(client, sender); err != nil || got.String() != want {
			t.Errorf("%s: %v %v, want %s", sender, got, err, want)
		}
	}
	if _, err := authorJID(client, "1:x@s.whatsapp.net"); err == nil {
		t.Error("nonsense accepted")
	}
}
