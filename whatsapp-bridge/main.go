// Package main is a WhatsApp bridge using whatsmeow.
// Patched for Vita Resort: Postgres-backed (no SQLite/volume), webhook on incoming, env-based config.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lib/pq"
	"github.com/mdp/qrterminal"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// envOrDefault returns the env var or fallback.
func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// requireEnv aborts if env var missing.
func requireEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "FATAL: missing required env var %s\n", key)
		os.Exit(2)
	}
	return v
}

// Message represents a chat message for our client
type Message struct {
	Time      time.Time
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

// Database handler for storing message history
type MessageStore struct {
	db *sql.DB
}

// NewMessageStore connects to Postgres and ensures the chats/messages tables exist.
// All tables live inside the schema configured via search_path on the DSN.
func NewMessageStore(dsn string) (*MessageStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMPTZ,
			last_read_at TIMESTAMPTZ
		);
		ALTER TABLE chats ADD COLUMN IF NOT EXISTS last_read_at TIMESTAMPTZ;
		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			timestamp TIMESTAMPTZ,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BYTEA,
			file_sha256 BYTEA,
			file_enc_sha256 BYTEA,
			file_length BIGINT,
			PRIMARY KEY (id, chat_jid)
		);
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archive_key TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archive_etag TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archived_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archive_error TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archive_attempts INT NOT NULL DEFAULT 0;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS archive_tried_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS edited_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS original_content TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS quoted_message_id TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS quoted_sender TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS quoted_text TEXT;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS delivered_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS read_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS played_at TIMESTAMPTZ;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS thumbnail BYTEA;
		ALTER TABLE messages ADD COLUMN IF NOT EXISTS card JSONB;
		CREATE TABLE IF NOT EXISTS calls (
			call_id TEXT PRIMARY KEY,
			from_jid TEXT NOT NULL,
			call_creator TEXT,
			is_group BOOLEAN DEFAULT FALSE,
			media TEXT,
			offered_at TIMESTAMPTZ,
			accepted_at TIMESTAMPTZ,
			terminated_at TIMESTAMPTZ,
			rejected_at TIMESTAMPTZ,
			terminate_reason TEXT,
			platform TEXT,
			version TEXT
		);
		CREATE INDEX IF NOT EXISTS calls_offered_at_idx ON calls (offered_at DESC);
		CREATE TABLE IF NOT EXISTS presence (
			jid TEXT PRIMARY KEY,
			online BOOLEAN NOT NULL,
			last_seen TIMESTAMPTZ,
			updated_at TIMESTAMPTZ NOT NULL
		);
		CREATE TABLE IF NOT EXISTS status_views (
			status_message_id TEXT,
			viewer_jid TEXT,
			viewed_at TIMESTAMPTZ,
			PRIMARY KEY (status_message_id, viewer_jid)
		);
		CREATE TABLE IF NOT EXISTS status_reactions (
			status_message_id TEXT,
			reactor_jid TEXT,
			reaction TEXT,
			reacted_at TIMESTAMPTZ,
			PRIMARY KEY (status_message_id, reactor_jid)
		);
		CREATE TABLE IF NOT EXISTS message_reactions (
			message_id TEXT,
			chat_jid TEXT,
			reactor_jid TEXT,
			reaction TEXT,
			reacted_at TIMESTAMPTZ,
			PRIMARY KEY (message_id, chat_jid, reactor_jid)
		);
	`); err != nil {
		db.Close()
		return nil, fmt.Errorf("create tables: %w", err)
	}
	return &MessageStore{db: db}, nil
}

// Close the database connection
func (store *MessageStore) Close() error {
	return store.db.Close()
}

// Store a chat in the database (Postgres upsert).
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		`INSERT INTO chats (jid, name, last_message_time) VALUES ($1, $2, $3)
		 ON CONFLICT (jid) DO UPDATE SET name = EXCLUDED.name, last_message_time = EXCLUDED.last_message_time`,
		jid, pgText(name), lastMessageTime,
	)
	return err
}

// UpdateLastRead records when a chat was last marked read, from a read
// receipt on any of the user's own linked devices (multi-device sync).
// Monotonic: never moves last_read_at backwards.
func (store *MessageStore) UpdateLastRead(chatJID string, readAt time.Time) error {
	_, err := store.db.Exec(
		`UPDATE chats SET last_read_at = $1 WHERE jid = $2 AND (last_read_at IS NULL OR last_read_at < $1)`,
		readAt, chatJID,
	)
	return err
}

// authoredBy is the ownership rule of every write to a stored message: only the
// author's own message may change the row. mine and sender are SQL expressions
// for the message at hand. One person appears as a LID or a phone number, bare
// or as a full JID (history sync). Between two people only is_from_me tells them
// apart; in a group or a status a row without a known author stays as it is.
func authoredBy(mine, sender string) string {
	user := func(col string) string { return `split_part(split_part(COALESCE(` + col + `, ''), '@', 1), ':', 1)` }
	a, b, chat := user("messages.sender"), user(sender), "messages.chat_jid"
	return `(messages.is_from_me = ` + mine + ` AND (messages.is_from_me
		OR ` + chat + ` LIKE '%@lid' OR ` + chat + ` LIKE '%@s.whatsapp.net'
		OR (` + a + ` NOT IN ('', split_part(` + chat + `, '@', 1)) AND (` + a + ` = ` + b + `
			OR EXISTS (SELECT 1 FROM whatsmeow_lid_map x
				WHERE (x.lid, x.pn) IN ((` + a + `, ` + b + `), (` + b + `, ` + a + `)))))))`
}

// pgText drops what Postgres cannot store. The sender chooses the text, and an
// error here would skip the ownership check above.
func pgText(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "\uFFFD")
}

// StoreMessage reports whether the row was written. The sender chooses the ID,
// so a message reusing somebody else's is refused: callers must then leave the
// existing row alone. Nothing else the sender writes may make the insert fail,
// so an error means a database problem.
func (store *MessageStore) StoreMessage(id, chatJID, sender, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) (bool, error) {
	content, filename, url = pgText(content), pgText(filename), pgText(url)
	// 160 is what the inbox accepts, and WhatsApp's own IDs are far shorter. An
	// index entry holds about 2700 bytes, so a very long ID could not be stored.
	if content == "" && mediaType == "" || len(id) > 160 || id != pgText(id) {
		return false, nil
	}
	if fileLength > math.MaxInt64 {
		fileLength = 0
	}
	res, err := store.db.Exec(
		`INSERT INTO messages
		(id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (id, chat_jid) DO UPDATE SET
			sender = EXCLUDED.sender,
			content = EXCLUDED.content,
			timestamp = EXCLUDED.timestamp,
			is_from_me = EXCLUDED.is_from_me,
			media_type = EXCLUDED.media_type,
			filename = EXCLUDED.filename,
			url = EXCLUDED.url,
			media_key = EXCLUDED.media_key,
			file_sha256 = EXCLUDED.file_sha256,
			file_enc_sha256 = EXCLUDED.file_enc_sha256,
			file_length = EXCLUDED.file_length,
			thumbnail = CASE WHEN messages.file_sha256 = EXCLUDED.file_sha256 THEN messages.thumbnail END,
			card = CASE WHEN messages.media_type = EXCLUDED.media_type THEN messages.card END
		WHERE `+authoredBy("EXCLUDED.is_from_me", "EXCLUDED.sender"),
		id, chatJID, sender, content, timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength,
	)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// StoredUnderOther reports whether a message we are about to import already has
// a row under the contact's other address (phone number or LID).
func (store *MessageStore) StoredUnderOther(id, chatJID string, forms []string, isFromMe bool) bool {
	var found bool
	err := store.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM messages
		WHERE id = $1 AND chat_jid = ANY($2) AND chat_jid <> $3 AND is_from_me = $4)`,
		id, pq.Array(forms), chatJID, isFromMe).Scan(&found)
	return err == nil && found
}

// SetQuote records which earlier message a reply quotes (WhatsApp's swipe-to-
// reply) and returns the quote as stored. Our own copy of the quoted row wins
// over the snippet carried in the reply: the snippet is sender-controlled, so a
// guest could otherwise "quote" a hotel message that was never sent and the
// drafter would trust it. The snippet is only the fallback for rows we never
// stored (before the bridge existed, or a missed history sync).
func (store *MessageStore) SetQuote(id, chatJID, sender string, mine bool, q quote) (quote, error) {
	q.ID, q.Sender, q.Text = pgText(q.ID), pgText(q.Sender), pgText(q.Text)
	if q.ID == "" {
		return q, nil
	}
	err := store.db.QueryRow(
		`WITH orig AS (
		   SELECT COALESCE(NULLIF(content, ''), '[' || media_type || ']') AS text, sender
		   FROM messages WHERE id = $3 AND chat_jid = $2)
		 UPDATE messages SET quoted_message_id = $3,
		   quoted_sender = COALESCE((SELECT sender FROM orig), NULLIF($4, '')),
		   quoted_text = COALESCE((SELECT text FROM orig), NULLIF($5, ''))
		 WHERE id = $1 AND chat_jid = $2 AND `+authoredBy("$6", "$7")+`
		 RETURNING COALESCE(quoted_sender, ''), COALESCE(quoted_text, '')`,
		id, chatJID, q.ID, q.Sender, q.Text, mine, sender).Scan(&q.Sender, &q.Text)
	if err == sql.ErrNoRows {
		return q, nil // reply row itself not stored (e.g. empty content)
	}
	return q, err
}

// quote is the reply-to pointer carried in a message's ContextInfo.
type quote struct {
	ID     string `json:"quoted_message_id,omitempty"`
	Sender string `json:"quoted_sender,omitempty"`
	Text   string `json:"quoted_text,omitempty"`
}

// extractQuote returns the message this one replies to, if any. ContextInfo
// lives on each content type separately, so check every type a guest can
// reply with (text, captioned media, voice note, sticker).
func extractQuote(msg *waProto.Message) quote {
	if msg == nil {
		return quote{}
	}
	var ci *waProto.ContextInfo
	switch {
	case msg.GetExtendedTextMessage() != nil:
		ci = msg.GetExtendedTextMessage().GetContextInfo()
	case msg.GetImageMessage() != nil:
		ci = msg.GetImageMessage().GetContextInfo()
	case msg.GetVideoMessage() != nil:
		ci = msg.GetVideoMessage().GetContextInfo()
	case msg.GetAudioMessage() != nil:
		ci = msg.GetAudioMessage().GetContextInfo()
	case msg.GetDocumentMessage() != nil:
		ci = msg.GetDocumentMessage().GetContextInfo()
	case stickerOf(msg) != nil:
		ci = stickerOf(msg).GetContextInfo()
	case msg.GetLocationMessage() != nil:
		ci = msg.GetLocationMessage().GetContextInfo()
	case msg.GetLiveLocationMessage() != nil:
		ci = msg.GetLiveLocationMessage().GetContextInfo()
	case msg.GetContactMessage() != nil:
		ci = msg.GetContactMessage().GetContextInfo()
	case msg.GetContactsArrayMessage() != nil:
		ci = msg.GetContactsArrayMessage().GetContextInfo()
	}
	if ci.GetStanzaID() == "" {
		return quote{}
	}
	qm := ci.GetQuotedMessage()
	text := extractTextContent(qm)
	sender := ci.GetParticipant()
	if i := strings.IndexByte(sender, '@'); i >= 0 {
		sender = sender[:i] // match messages.sender, which stores the bare user
	}
	return quote{ID: ci.GetStanzaID(), Sender: sender, Text: text}
}

// RecordReceipt stores the recipient's ticks on our own messages: delivered
// (two grey), read (two blue), played (voice note listened to). A later tick
// implies the earlier ones, since a read receipt can arrive without a
// delivered one. Each column keeps its first time. chats holds the receipt's
// chat in both its phone and LID forms (we may have stored either), so a
// receipt can only tick messages in its own chat. In a group the first
// participant's receipt wins.
func (store *MessageStore) RecordReceipt(ids, chats []string, rt types.ReceiptType, at time.Time) error {
	var set string
	switch rt {
	case types.ReceiptTypeDelivered:
		set = `delivered_at = COALESCE(delivered_at, $2)`
	case types.ReceiptTypeRead:
		set = `delivered_at = COALESCE(delivered_at, $2), read_at = COALESCE(read_at, $2)`
	case types.ReceiptTypePlayed:
		set = `delivered_at = COALESCE(delivered_at, $2), read_at = COALESCE(read_at, $2), played_at = COALESCE(played_at, $2)`
	default:
		return nil
	}
	_, err := store.db.Exec(`UPDATE messages SET `+set+` WHERE id = ANY($1) AND is_from_me AND chat_jid = ANY($3)`, pq.Array(ids), at, pq.Array(chats))
	return err
}

// UnreadInbound returns a chat's inbound message ids newer than its
// last_read_at, grouped by sender (MarkRead takes one sender per call).
func (store *MessageStore) UnreadInbound(chatJID string) (map[string][]string, error) {
	rows, err := store.db.Query(
		`SELECT m.id, m.sender FROM messages m LEFT JOIN chats c ON c.jid = m.chat_jid
		 WHERE m.chat_jid = $1 AND NOT m.is_from_me AND m.deleted_at IS NULL AND m.`+realMessage+`
		   AND m.timestamp > COALESCE(c.last_read_at, '-infinity')
		 ORDER BY m.timestamp`, chatJID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var id, sender string
		if err := rows.Scan(&id, &sender); err != nil {
			return nil, err
		}
		out[sender] = append(out[sender], id)
	}
	return out, rows.Err()
}

// RecordPresence keeps the latest online / last-seen state per contact. A zero
// lastSeen (contact hides it) keeps the last known value.
func (store *MessageStore) RecordPresence(jid string, online bool, lastSeen time.Time) error {
	var ls any
	if !lastSeen.IsZero() {
		ls = lastSeen
	}
	_, err := store.db.Exec(
		`INSERT INTO presence (jid, online, last_seen, updated_at) VALUES ($1, $2, $3, now())
		 ON CONFLICT (jid) DO UPDATE SET online = EXCLUDED.online,
		   last_seen = COALESCE(EXCLUDED.last_seen, presence.last_seen), updated_at = now()`,
		jid, online, ls)
	return err
}

// GetPresence returns the newest stored presence across a contact's JID forms.
func (store *MessageStore) GetPresence(jids []string) (online bool, lastSeen *time.Time, updated time.Time, found bool, err error) {
	err = store.db.QueryRow(
		`SELECT online, last_seen, updated_at FROM presence WHERE jid = ANY($1) ORDER BY updated_at DESC LIMIT 1`,
		pq.Array(jids)).Scan(&online, &lastSeen, &updated)
	if err == sql.ErrNoRows {
		return false, nil, time.Time{}, false, nil
	}
	return online, lastSeen, updated, err == nil, err
}

// presenceWaiters lets /api/last-seen block until the presence reply for a
// contact it just subscribed to arrives.
var (
	presenceMu      sync.Mutex
	presenceWaiters = map[string][]chan struct{}{}
)

// notifyPresence wakes waiters with a non-blocking send on a 1-slot channel,
// never a close: one waiter sits under both a contact's phone and LID keys, so
// two events would otherwise close it twice and panic the bridge.
func notifyPresence(jid string) {
	presenceMu.Lock()
	defer presenceMu.Unlock()
	for _, ch := range presenceWaiters[jid] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// removePresenceWaiter unregisters ch from every key, so finished or timed-out
// requests don't accumulate.
func removePresenceWaiter(keys []string, ch chan struct{}) {
	presenceMu.Lock()
	defer presenceMu.Unlock()
	for _, k := range keys {
		list := presenceWaiters[k]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(presenceWaiters, k)
		} else {
			presenceWaiters[k] = list
		}
	}
}

// chats, here and below, is every address of the chat (chatForms): a row may be
// stored under the number while the edit names the LID, or the other way round.
//
// ApplyEdit records an edit: content becomes the new text and the first
// pre-edit text is kept in original_content, so a draft-vs-sent diff survives
// any number of edits. Ownership is enforced in the WHERE: only the original
// author (fromMe, or the same sender) can rewrite a row, so a group participant
// can't forge an edit against someone else's message id.
func (store *MessageStore) ApplyEdit(id string, chats []string, content string, at time.Time, fromMe bool, sender string) error {
	_, err := store.db.Exec(
		`UPDATE messages SET original_content = COALESCE(original_content, content),
		 content = $3, edited_at = $4
		 WHERE id = $1 AND chat_jid = ANY($2) AND `+authoredBy("$5", "$6"),
		id, pq.Array(chats), pgText(content), at, fromMe, sender)
	return err
}

// MarkDeleted flags a revoked ("deleted for everyone") message. The row and its
// content are kept: the WhatsApp clients hide it, our log stays an audit trail.
// Same ownership guard as ApplyEdit; asAdmin skips it for a revoke we sent
// ourselves as group admin. Inbound admin revokes in groups are not logged.
func (store *MessageStore) MarkDeleted(id string, chats []string, at time.Time, fromMe bool, sender string, asAdmin bool) error {
	_, err := store.db.Exec(
		`UPDATE messages SET deleted_at = $3
		 WHERE id = $1 AND chat_jid = ANY($2) AND ($6 OR `+authoredBy("$4", "$5")+`)`,
		id, pq.Array(chats), at, fromMe, sender, asAdmin)
	return err
}

// GetMessageMeta returns what /api/edit and /api/delete need to refuse an
// edit/delete WhatsApp would silently ignore. found=false means the bridge never
// persisted the row (e.g. sent from the phone before a backfill); callers then
// skip the pre-checks rather than block.
func (store *MessageStore) GetMessageMeta(id string, chats []string) (isFromMe bool, ts time.Time, mediaType string, found bool, err error) {
	var mt sql.NullString
	err = store.db.QueryRow(
		`SELECT is_from_me, timestamp, media_type FROM messages WHERE id = $1 AND chat_jid = ANY($2)
		 ORDER BY is_from_me DESC LIMIT 1`,
		id, pq.Array(chats)).Scan(&isFromMe, &ts, &mt)
	if err == sql.ErrNoRows {
		return false, time.Time{}, "", false, nil
	}
	return isFromMe, ts, mt.String, err == nil, err
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		`SELECT sender, content, timestamp, is_from_me, media_type, filename
		 FROM messages WHERE chat_jid = $1 ORDER BY timestamp DESC LIMIT $2`,
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		err := rows.Scan(&msg.Sender, &msg.Content, &timestamp, &msg.IsFromMe, &msg.MediaType, &msg.Filename)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		messages = append(messages, msg)
	}
	return messages, nil
}

// GetLatestMessageAnchor returns the newest message in a chat with the fields
// BuildHistorySyncRequest needs. Empty id means the chat has no rows yet.
func (store *MessageStore) GetLatestMessageAnchor(chatJID string) (id string, isFromMe bool, ts time.Time, err error) {
	err = store.db.QueryRow(
		`SELECT id, is_from_me, timestamp FROM messages WHERE chat_jid = $1 AND `+realMessage+` ORDER BY timestamp DESC LIMIT 1`,
		chatJID,
	).Scan(&id, &isFromMe, &ts)
	if err == sql.ErrNoRows {
		return "", false, time.Time{}, nil
	}
	return id, isFromMe, ts, err
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query(`SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}
	return chats, nil
}

// UnreadMessage is one message newer than a chat's last_read_at.
type UnreadMessage struct {
	Timestamp time.Time `json:"timestamp"`
	Sender    string    `json:"sender"`
	Content   string    `json:"content"`
}

// UnreadChat groups a chat's unread messages, using last_read_at synced from
// read receipts on any of the user's linked devices (see UpdateLastRead). A
// null last_read_at means the chat has never been marked read, so every
// inbound message counts as unread.
type UnreadChat struct {
	ChatJID    string          `json:"chat_jid"`
	ChatName   string          `json:"chat_name"`
	LastReadAt *time.Time      `json:"last_read_at"`
	Messages   []UnreadMessage `json:"messages"`
}

// GetUnreadChats returns, per 1:1 chat (groups and status excluded), the
// inbound messages newer than the chat's last_read_at.
func (store *MessageStore) GetUnreadChats() ([]UnreadChat, error) {
	rows, err := store.db.Query(`
		SELECT m.chat_jid, c.name, c.last_read_at, m.timestamp, m.sender, m.content
		FROM messages m
		JOIN chats c ON c.jid = m.chat_jid
		WHERE m.is_from_me = false
		  AND c.jid NOT LIKE '%@g.us'
		  AND c.jid <> 'status@broadcast'
		  AND m.timestamp > COALESCE(c.last_read_at, '-infinity')
		ORDER BY m.chat_jid, m.timestamp ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	order := []string{}
	byChat := map[string]*UnreadChat{}
	for rows.Next() {
		var chatJID, name, sender, content string
		var lastReadAt sql.NullTime
		var ts time.Time
		if err := rows.Scan(&chatJID, &name, &lastReadAt, &ts, &sender, &content); err != nil {
			return nil, err
		}
		uc, ok := byChat[chatJID]
		if !ok {
			uc = &UnreadChat{ChatJID: chatJID, ChatName: name}
			if lastReadAt.Valid {
				uc.LastReadAt = &lastReadAt.Time
			}
			byChat[chatJID] = uc
			order = append(order, chatJID)
		}
		uc.Messages = append(uc.Messages, UnreadMessage{Timestamp: ts, Sender: sender, Content: content})
	}
	result := make([]UnreadChat, 0, len(order))
	for _, jid := range order {
		result = append(result, *byChat[jid])
	}
	return result, nil
}

// StatusRow is one status others posted, read back from the messages table.
type StatusRow struct {
	MessageID string    `json:"message_id"`
	Sender    string    `json:"sender"`
	MediaType string    `json:"media_type"`
	Content   string    `json:"content"`
	Timestamp time.Time `json:"timestamp"`
}

// GetStatuses returns recent statuses others posted (chat_jid = status@broadcast,
// not from us), newest first.
func (store *MessageStore) GetStatuses(limit int) ([]StatusRow, error) {
	rows, err := store.db.Query(
		`SELECT id, sender, media_type, content, timestamp
		 FROM messages WHERE chat_jid = 'status@broadcast' AND is_from_me = false
		 ORDER BY timestamp DESC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	statuses := []StatusRow{}
	for rows.Next() {
		var s StatusRow
		if err := rows.Scan(&s.MessageID, &s.Sender, &s.MediaType, &s.Content, &s.Timestamp); err != nil {
			return nil, err
		}
		statuses = append(statuses, s)
	}
	return statuses, nil
}

// isStatusView: a read/played receipt in status@broadcast sent by someone else.
// Our own devices also send these when Ralph views other people's statuses
// (IsFromMe, participant = us); those were wrongly counted as views of ours.
func isStatusView(v *events.Receipt) bool {
	return v.MessageSource.Chat == types.StatusBroadcastJID && !v.MessageSource.IsFromMe &&
		(v.Type == types.ReceiptTypeRead || v.Type == types.ReceiptTypePlayed)
}

// RecordStatusView upserts one (status_message_id, viewer) row when someone
// views our status. Capture is forward-only: no backfill of views before deploy.
func (store *MessageStore) RecordStatusView(statusMessageID, viewerJID string, viewedAt time.Time) error {
	if statusMessageID == "" || viewerJID == "" {
		return nil
	}
	_, err := store.db.Exec(
		`INSERT INTO status_views (status_message_id, viewer_jid, viewed_at)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (status_message_id, viewer_jid) DO UPDATE SET viewed_at = EXCLUDED.viewed_at`,
		statusMessageID, viewerJID, viewedAt,
	)
	return err
}

// StatusView is one viewer of one status post.
type StatusView struct {
	ViewerJID string    `json:"viewer_jid"`
	ViewedAt  time.Time `json:"viewed_at"`
}

// GetStatusViews returns viewers of our statuses. If messageID is set, only that
// post's viewers; otherwise the latest 100 rows across all posts. Newest first.
func (store *MessageStore) GetStatusViews(messageID string, limit int) ([]StatusView, error) {
	var rows *sql.Rows
	var err error
	if messageID != "" {
		rows, err = store.db.Query(
			`SELECT viewer_jid, viewed_at FROM status_views
			 WHERE status_message_id = $1 ORDER BY viewed_at DESC LIMIT $2`,
			messageID, limit,
		)
	} else {
		rows, err = store.db.Query(
			`SELECT viewer_jid, viewed_at FROM status_views
			 ORDER BY viewed_at DESC LIMIT $1`,
			limit,
		)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	views := []StatusView{}
	for rows.Next() {
		var v StatusView
		if err := rows.Scan(&v.ViewerJID, &v.ViewedAt); err != nil {
			return nil, err
		}
		views = append(views, v)
	}
	return views, nil
}

// RecordStatusReaction upserts one (status_message_id, reactor) row when someone
// reacts to our status. An empty reaction means they cleared it, matching
// /api/status-react's own empty-reaction-clears semantics: delete the row
// instead of storing an empty one.
func (store *MessageStore) RecordStatusReaction(statusMessageID, reactorJID, reaction string, reactedAt time.Time) error {
	if statusMessageID == "" || reactorJID == "" {
		return nil
	}
	if reaction == "" {
		_, err := store.db.Exec(
			`DELETE FROM status_reactions WHERE status_message_id = $1 AND reactor_jid = $2`,
			statusMessageID, reactorJID,
		)
		return err
	}
	_, err := store.db.Exec(
		`INSERT INTO status_reactions (status_message_id, reactor_jid, reaction, reacted_at)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (status_message_id, reactor_jid) DO UPDATE SET reaction = EXCLUDED.reaction, reacted_at = EXCLUDED.reacted_at`,
		statusMessageID, reactorJID, reaction, reactedAt,
	)
	return err
}

// RecordMessageReaction upserts one reaction on an ordinary chat message (ours
// or theirs, including reactions from our own phone). Empty clears it, like
// RecordStatusReaction. Read by jobs that treat a reaction as an approval.
func (store *MessageStore) RecordMessageReaction(messageID, chatJID, reactorJID, reaction string, reactedAt time.Time) error {
	if messageID == "" || chatJID == "" || reactorJID == "" {
		return nil
	}
	if reaction == "" {
		_, err := store.db.Exec(
			`DELETE FROM message_reactions WHERE message_id = $1 AND chat_jid = $2 AND reactor_jid = $3`,
			messageID, chatJID, reactorJID,
		)
		return err
	}
	_, err := store.db.Exec(
		`INSERT INTO message_reactions (message_id, chat_jid, reactor_jid, reaction, reacted_at)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (message_id, chat_jid, reactor_jid) DO UPDATE SET reaction = EXCLUDED.reaction, reacted_at = EXCLUDED.reacted_at`,
		messageID, chatJID, reactorJID, reaction, reactedAt,
	)
	return err
}

// StatusReaction is one reactor's emoji on one of our status posts.
type StatusReaction struct {
	ReactorJID string    `json:"reactor_jid"`
	Reaction   string    `json:"reaction"`
	ReactedAt  time.Time `json:"reacted_at"`
}

// GetStatusReactions returns reactions to one of our status posts, newest first.
func (store *MessageStore) GetStatusReactions(messageID string, limit int) ([]StatusReaction, error) {
	rows, err := store.db.Query(
		`SELECT reactor_jid, reaction, reacted_at FROM status_reactions
		 WHERE status_message_id = $1 ORDER BY reacted_at DESC LIMIT $2`,
		messageID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	reactions := []StatusReaction{}
	for rows.Next() {
		var r StatusReaction
		if err := rows.Scan(&r.ReactorJID, &r.Reaction, &r.ReactedAt); err != nil {
			return nil, err
		}
		reactions = append(reactions, r)
	}
	return reactions, nil
}

// RecordCallOffer upserts the initial CALL row when an incoming WhatsApp call arrives.
// Both CallOffer (1:1) and CallOfferNotice (group/offline) land here.
func (store *MessageStore) RecordCallOffer(callID, fromJID, callCreator, media, platform, version string, isGroup bool, ts time.Time) error {
	if callID == "" {
		return nil
	}
	_, err := store.db.Exec(
		`INSERT INTO calls (call_id, from_jid, call_creator, is_group, media, offered_at, platform, version)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		 ON CONFLICT (call_id) DO UPDATE SET
		   from_jid = EXCLUDED.from_jid,
		   call_creator = COALESCE(NULLIF(EXCLUDED.call_creator,''), calls.call_creator),
		   is_group = EXCLUDED.is_group,
		   media = COALESCE(NULLIF(EXCLUDED.media,''), calls.media),
		   offered_at = COALESCE(calls.offered_at, EXCLUDED.offered_at),
		   platform = COALESCE(NULLIF(EXCLUDED.platform,''), calls.platform),
		   version = COALESCE(NULLIF(EXCLUDED.version,''), calls.version)`,
		callID, fromJID, callCreator, isGroup, media, ts, platform, version,
	)
	return err
}

// RecordCallAccept stamps the moment the call was picked up.
func (store *MessageStore) RecordCallAccept(callID string, ts time.Time) error {
	if callID == "" {
		return nil
	}
	_, err := store.db.Exec(
		`UPDATE calls SET accepted_at = $2 WHERE call_id = $1 AND accepted_at IS NULL`,
		callID, ts,
	)
	return err
}

// RecordCallReject stamps the moment the callee rejected the call.
func (store *MessageStore) RecordCallReject(callID string, ts time.Time) error {
	if callID == "" {
		return nil
	}
	_, err := store.db.Exec(
		`UPDATE calls SET rejected_at = $2 WHERE call_id = $1 AND rejected_at IS NULL`,
		callID, ts,
	)
	return err
}

// MissedCall is an incoming call that ended with nobody answering or declining
// it on any device.
type MissedCall struct {
	FromJID, Creator, Media string
	IsGroup                 bool
	OfferedAt, EndedAt      time.Time
}

// RecordCallTerminate stamps the moment the call ended + its reason, and
// returns the call when it was missed. Answered or declined on the phone shows
// up as accepted_at / rejected_at (reasons accepted_elsewhere /
// rejected_elsewhere); a call with neither just rang out. The terminated_at IS
// NULL guard makes a duplicate terminate event return nil, so the missed-call
// webhook fires once per call.
func (store *MessageStore) RecordCallTerminate(callID, reason string, ts time.Time) (*MissedCall, error) {
	if callID == "" {
		return nil, nil
	}
	var mc MissedCall
	var creator, media sql.NullString
	var offered sql.NullTime
	var missed bool
	err := store.db.QueryRow(
		`UPDATE calls SET terminated_at = $2, terminate_reason = $3
		 WHERE call_id = $1 AND terminated_at IS NULL
		 RETURNING from_jid, call_creator, media, is_group, offered_at,
		   accepted_at IS NULL AND rejected_at IS NULL AND $3 NOT IN ('accepted_elsewhere', 'rejected_elsewhere')`,
		callID, ts, reason,
	).Scan(&mc.FromJID, &creator, &media, &mc.IsGroup, &offered, &missed)
	if err == sql.ErrNoRows || (err == nil && !missed) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	mc.Creator, mc.Media, mc.OfferedAt, mc.EndedAt = creator.String, media.String, offered.Time, endedAt(ts, offered.Time)
	return &mc, nil
}

// Extract text content from a message
func extractTextContent(msg *waProto.Message) string {
	if msg == nil {
		return ""
	}
	if text := msg.GetConversation(); text != "" {
		return text
	} else if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	}
	// Media captions (statuses and chat media alike). History sync hands us the
	// raw message, so also look through the wrappers live events already peel.
	if c := msg.GetImageMessage().GetCaption() + msg.GetVideoMessage().GetCaption() + msg.GetDocumentMessage().GetCaption(); c != "" {
		return c
	}
	for _, inner := range []*waProto.Message{
		msg.GetDocumentWithCaptionMessage().GetMessage(), msg.GetEphemeralMessage().GetMessage(),
		msg.GetViewOnceMessage().GetMessage(), msg.GetViewOnceMessageV2().GetMessage(),
	} {
		if t := extractTextContent(inner); t != "" {
			return t
		}
	}
	return cardOf(msg).text(msg)
}

// SendMessageResponse represents the response for the send message API
type SendMessageResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
	// MessageID is the WhatsApp server message ID assigned by whatsmeow once
	// the send is accepted. Callers treat a non-empty MessageID as proof the
	// message was actually accepted by WhatsApp (not merely that the HTTP call
	// returned 200), and only then mark their own log row "sent".
	MessageID string `json:"message_id,omitempty"`
}

// SendMessageRequest represents the request body for the send message API.
//
// Three mutually exclusive (but pairwise-compatible) delivery modes:
//  1. Text only             — Message is set, no media.
//  2. Media from filesystem — MediaPath points at a file on the bridge
//     container; Message becomes the caption.
//  3. Media from caller     — MediaBase64 is base64-encoded raw bytes,
//     Filename is the original filename (used as
//     DocumentMessage.FileName / Title so the
//     recipient sees the real name, not a UUID),
//     MimeType is optional (derived from filename
//     extension when empty). Message becomes caption.
//
// MediaBase64 takes priority over MediaPath if both are present.
type SendMessageRequest struct {
	Recipient   string `json:"recipient"`
	Message     string `json:"message"`
	MediaPath   string `json:"media_path,omitempty"`
	MediaBase64 string `json:"media_base64,omitempty"`
	Filename    string `json:"filename,omitempty"`
	MimeType    string `json:"mime_type,omitempty"`
	// Mentions tags people in a text message. Each entry is a full JID or
	// bare phone digits; write "@<digits>" in Message where the tag goes.
	Mentions []string `json:"mentions,omitempty"`
}

// ReactRequest is the body for /api/react. The caller already has all fields
// from its messages table, so they are passed explicitly rather than
// re-resolved. An empty Reaction clears a previously sent reaction.
type ReactRequest struct {
	ChatJID   string `json:"chat_jid"`   // full chat JID the target message lives in
	MessageID string `json:"message_id"` // target message's id
	Sender    string `json:"sender"`     // JID of the original message's sender
	Reaction  string `json:"reaction"`   // emoji, e.g. "❤️"; empty clears the reaction
}

// StatusReplyRequest is the body for /api/status-reply. A status reply is a
// normal ExtendedTextMessage sent to the poster's DM, carrying a ContextInfo
// that threads it to their status@broadcast post.
type StatusReplyRequest struct {
	Recipient       string `json:"recipient"`         // digits of the poster's phone, routes the DM
	StatusMessageID string `json:"status_message_id"` // the status post's id
	Participant     string `json:"participant"`       // poster: full JID (<lid>@lid), or bare digits resolved via the LID store
	Message         string `json:"message"`           // the reply text
	QuotedType      string `json:"quoted_type"`       // ignored: the quote is rebuilt from the stored status row
}

// ReplyRequest is the body for /api/reply. A quoted reply is a normal
// ExtendedTextMessage sent to the chat, carrying a ContextInfo that quotes a
// specific earlier message (StanzaID + Participant + QuotedMessage). The
// caller has all fields from its messages table.
type ReplyRequest struct {
	ChatJID    string `json:"chat_jid"`    // full chat JID the reply and quoted message live in
	MessageID  string `json:"message_id"`  // id of the message being replied to
	Sender     string `json:"sender"`      // JID of the quoted message's sender
	QuotedText string `json:"quoted_text"` // text of the quoted message (best-effort context, may be empty)
	Message    string `json:"message"`     // the reply text
}

// EditRequest is the body for /api/edit. Only our own text messages can be
// edited, and only within WhatsApp's 15 minute window.
type EditRequest struct {
	ChatJID   string `json:"chat_jid"`
	MessageID string `json:"message_id"`
	Message   string `json:"message"` // the new text
}

// DeleteRequest is the body for /api/delete ("delete for everyone"). Sender is
// optional: empty means our own message; a group admin deleting someone else's
// message passes that participant's JID.
type DeleteRequest struct {
	ChatJID   string `json:"chat_jid"`
	MessageID string `json:"message_id"`
	Sender    string `json:"sender,omitempty"`
}

// WhatsApp's windows. Past them the server still accepts the protocol message
// but recipients' clients ignore it, so the send "succeeds" and nothing changes.
// We refuse up front instead of reporting a phantom success.
const (
	editWindow   = 15 * time.Minute
	deleteWindow = 60 * time.Hour
)

// StatusReactRequest is the body for /api/status-react. Reacting to a status is
// a normal reaction whose target key lives in status@broadcast: chat is the
// status broadcast JID, sender is the poster, id is the status post id.
type StatusReactRequest struct {
	StatusMessageID string `json:"status_message_id"` // the status post's id
	Participant     string `json:"participant"`       // poster: full JID (<lid>@lid), or bare digits resolved via the LID store
	Reaction        string `json:"reaction"`          // emoji; empty clears
}

// WebhookPayload is what we POST to WEBHOOK_URL on every incoming message.
type WebhookPayload struct {
	Account    string    `json:"account"`
	MessageID  string    `json:"message_id"`
	ChatJID    string    `json:"chat_jid"`
	Sender     string    `json:"sender"`
	SenderName string    `json:"sender_name,omitempty"`
	IsFromMe   bool      `json:"is_from_me"`
	IsGroup    bool      `json:"is_group"`
	Content    string    `json:"content"`
	MediaType  string    `json:"media_type,omitempty"`
	Filename   string    `json:"filename,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
	quote                // set when this message replies to an earlier one
	// Event is empty for a message. "missed_call" marks a call nobody answered:
	// Content then carries a readable line, and CallID / CallMedia the call.
	Event     string `json:"event,omitempty"`
	CallID    string `json:"call_id,omitempty"`
	CallMedia string `json:"call_media,omitempty"`
}

// maxMediaBytes caps accepted media payload size to protect the bridge from
// OOM on huge uploads. WhatsApp's own limits are 100 MB for documents and
// 16 MB for images/videos, but base64 inflates by ~33% and the HTTP server
// enforces a 25 MB limit on the request body — so raw bytes after decode
// are realistically under ~18 MB. Set cap a little higher to leave headroom.
const maxMediaBytes = 25 * 1024 * 1024

// resolveMediaKind maps a filename (by extension) to a whatsmeow.MediaType
// plus a reasonable mime type. For common document extensions it returns a
// specific mime (application/pdf, etc.) instead of the
// application/octet-stream fallback — WhatsApp uses this mime to choose the
// icon and preview strategy on the recipient's device, so a real mime makes
// the document render as "PDF / 120 KB" instead of a generic file card.
func resolveMediaKind(filename string) (whatsmeow.MediaType, string) {
	idx := strings.LastIndex(filename, ".")
	if idx < 0 {
		return whatsmeow.MediaDocument, "application/octet-stream"
	}
	ext := strings.ToLower(filename[idx+1:])
	switch ext {
	case "jpg", "jpeg":
		return whatsmeow.MediaImage, "image/jpeg"
	case "png":
		return whatsmeow.MediaImage, "image/png"
	case "gif":
		return whatsmeow.MediaImage, "image/gif"
	case "webp":
		return whatsmeow.MediaImage, "image/webp"
	case "ogg":
		return whatsmeow.MediaAudio, "audio/ogg; codecs=opus"
	case "mp3":
		return whatsmeow.MediaAudio, "audio/mpeg"
	case "m4a", "aac", "wav", "opus", "amr", "flac", "caf":
		return whatsmeow.MediaAudio, "audio/" + ext // transcoded to Opus before upload
	case "mp4":
		return whatsmeow.MediaVideo, "video/mp4"
	case "avi":
		return whatsmeow.MediaVideo, "video/avi"
	case "mov":
		return whatsmeow.MediaVideo, "video/quicktime"
	case "pdf":
		return whatsmeow.MediaDocument, "application/pdf"
	case "doc":
		return whatsmeow.MediaDocument, "application/msword"
	case "docx":
		return whatsmeow.MediaDocument, "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
	case "xls":
		return whatsmeow.MediaDocument, "application/vnd.ms-excel"
	case "xlsx":
		return whatsmeow.MediaDocument, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	case "ppt":
		return whatsmeow.MediaDocument, "application/vnd.ms-powerpoint"
	case "pptx":
		return whatsmeow.MediaDocument, "application/vnd.openxmlformats-officedocument.presentationml.presentation"
	case "csv":
		return whatsmeow.MediaDocument, "text/csv"
	case "txt":
		return whatsmeow.MediaDocument, "text/plain"
	case "zip":
		return whatsmeow.MediaDocument, "application/zip"
	default:
		return whatsmeow.MediaDocument, "application/octet-stream"
	}
}

// Function to send a WhatsApp message.
//
// When mediaBase64 is set it takes priority over mediaPath: the caller has
// streamed bytes directly and we should NOT try to read a file. Filename is
// used as DocumentMessage.FileName / Title so the recipient sees the real
// name the sender intended (e.g. "Facture Proforma.pdf") rather than a
// server-generated temp filename.
func sendWhatsAppMessage(
	client *whatsmeow.Client,
	messageStore *MessageStore,
	recipient, message, mediaPath, mediaBase64, filename, mimeTypeOverride string,
	mentions []string,
) (bool, string, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp", ""
	}

	recipientJID, registered, resolveErr := resolveCanonicalChatJID(client, recipient)
	switch {
	case resolveErr != nil && strings.Contains(recipient, "@"):
		return false, fmt.Sprintf("Error parsing JID: %v", resolveErr), ""
	case resolveErr != nil:
		// usync / network blip. Fall back to the naive JID rather than block
		// a send that may well succeed; the caller's retry loop is the
		// backstop.
		recipientJID = types.JID{User: recipient, Server: "s.whatsapp.net"}
	case !registered:
		// Definitive negative. Surface a terminal "not registered" error so
		// the caller marks the number unreachable and alerts a human instead
		// of phantom-succeeding.
		return false, fmt.Sprintf("recipient not registered on whatsapp: %s", recipient), ""
	}

	msg := &waProto.Message{}

	// Decide which media source to use. Base64 wins over filesystem path so
	// callers outside the Railway private network (where the bridge's
	// filesystem is unreachable) can still send media.
	var mediaData []byte
	var docFilename string // used for DocumentMessage Title + FileName
	var mediaType whatsmeow.MediaType
	var mimeType string

	switch {
	case mediaBase64 != "":
		raw, decodeErr := base64.StdEncoding.DecodeString(mediaBase64)
		if decodeErr != nil {
			return false, fmt.Sprintf("Invalid base64 payload: %v", decodeErr), ""
		}
		if len(raw) > maxMediaBytes {
			return false, fmt.Sprintf("Media too large: %d bytes (cap %d)", len(raw), maxMediaBytes), ""
		}
		mediaData = raw
		docFilename = filename
		if docFilename == "" {
			// Fallback: no filename provided → invent one from timestamp.
			// Extension-less so resolveMediaKind falls back to octet-stream.
			docFilename = fmt.Sprintf("file_%d", time.Now().Unix())
		}
		mediaType, mimeType = resolveMediaKind(docFilename)
		if override := strings.TrimSpace(mimeTypeOverride); override != "" {
			mimeType = override
		}

		// Persist to a short-lived temp file with 0600 perms. Documents may
		// contain sensitive data (bank details, passports, contracts) so we
		// don't want them world-readable even briefly. The file is only used
		// by analyzeOggOpus for audio — for other media types we could skip
		// it entirely, but writing + deferring removal keeps the code path
		// uniform. Cleanup is unconditional even on upload failure.
		tmpPath, tmpErr := writeSecureTempFile(raw, filepath.Ext(docFilename))
		if tmpErr != nil {
			return false, fmt.Sprintf("Error writing temp file: %v", tmpErr), ""
		}
		defer os.Remove(tmpPath)

	case mediaPath != "":
		data, readErr := os.ReadFile(mediaPath)
		if readErr != nil {
			return false, fmt.Sprintf("Error reading media file: %v", readErr), ""
		}
		mediaData = data
		docFilename = mediaPath[strings.LastIndex(mediaPath, "/")+1:]
		mediaType, mimeType = resolveMediaKind(docFilename)
		if override := strings.TrimSpace(mimeTypeOverride); override != "" {
			mimeType = override
		}

	default:
		// Pure text message.
		if len(mentions) > 0 {
			var jids []string
			message, jids = resolveMentions(client, recipientJID, message, mentions)
			msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{
				Text:        proto.String(message),
				ContextInfo: &waProto.ContextInfo{MentionedJID: jids},
			}
		} else {
			msg.Conversation = proto.String(message)
		}
		resp, err := client.SendMessage(context.Background(), recipientJID, msg)
		if err != nil {
			return false, fmt.Sprintf("Error sending message: %v", err), ""
		}
		persistOutbound(client, messageStore, resp.ID, recipientJID, message, "", "", whatsmeow.UploadResponse{})
		return true, fmt.Sprintf("Message sent to %s", recipient), resp.ID
	}

	// A voice note only plays as one when it is Ogg/Opus: an mp3 or m4a sent
	// with PTT=true shows a broken bubble or no duration. Anything else is
	// transcoded first, so callers can send whatever their recorder produced.
	if mediaType == whatsmeow.MediaAudio {
		if _, _, oggErr := analyzeOggOpus(mediaData); oggErr != nil {
			opus, convErr := toOpusVoice(mediaData, filepath.Ext(docFilename))
			if convErr != nil {
				return false, fmt.Sprintf("Error converting audio to a voice note: %v", convErr), ""
			}
			mediaData, mimeType = opus, "audio/ogg; codecs=opus"
			docFilename = strings.TrimSuffix(docFilename, filepath.Ext(docFilename)) + ".ogg"
		} else {
			mimeType = "audio/ogg; codecs=opus"
		}
	}

	resp, err := client.Upload(context.Background(), mediaData, mediaType)
	if err != nil {
		return false, fmt.Sprintf("Error uploading media: %v", err), ""
	}
	switch mediaType {
	case whatsmeow.MediaImage:
		msg.ImageMessage = &waProto.ImageMessage{
			Caption: proto.String(message), Mimetype: proto.String(mimeType),
			URL: &resp.URL, DirectPath: &resp.DirectPath, MediaKey: resp.MediaKey,
			FileEncSHA256: resp.FileEncSHA256, FileSHA256: resp.FileSHA256, FileLength: &resp.FileLength,
		}
	case whatsmeow.MediaAudio:
		var seconds uint32 = 30
		var waveform []byte
		if strings.Contains(mimeType, "ogg") {
			analyzedSeconds, analyzedWaveform, err := analyzeOggOpus(mediaData)
			if err == nil {
				seconds, waveform = analyzedSeconds, analyzedWaveform
			} else {
				return false, fmt.Sprintf("Failed to analyze Ogg Opus file: %v", err), ""
			}
		}
		msg.AudioMessage = &waProto.AudioMessage{
			Mimetype: proto.String(mimeType), URL: &resp.URL, DirectPath: &resp.DirectPath,
			MediaKey: resp.MediaKey, FileEncSHA256: resp.FileEncSHA256, FileSHA256: resp.FileSHA256,
			FileLength: &resp.FileLength, Seconds: proto.Uint32(seconds), PTT: proto.Bool(true), Waveform: waveform,
		}
	case whatsmeow.MediaVideo:
		msg.VideoMessage = &waProto.VideoMessage{
			Caption: proto.String(message), Mimetype: proto.String(mimeType),
			URL: &resp.URL, DirectPath: &resp.DirectPath, MediaKey: resp.MediaKey,
			FileEncSHA256: resp.FileEncSHA256, FileSHA256: resp.FileSHA256, FileLength: &resp.FileLength,
		}
	case whatsmeow.MediaDocument:
		msg.DocumentMessage = &waProto.DocumentMessage{
			Title:    proto.String(docFilename),
			FileName: proto.String(docFilename),
			Caption:  proto.String(message), Mimetype: proto.String(mimeType),
			URL: &resp.URL, DirectPath: &resp.DirectPath, MediaKey: resp.MediaKey,
			FileEncSHA256: resp.FileEncSHA256, FileSHA256: resp.FileSHA256, FileLength: &resp.FileLength,
		}
	}

	sendResp, err := client.SendMessage(context.Background(), recipientJID, msg)
	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err), ""
	}
	persistOutbound(client, messageStore, sendResp.ID, recipientJID, message, mediaTypeLabel(mediaType), docFilename, resp)
	return true, fmt.Sprintf("Message sent to %s", recipient), sendResp.ID
}

// resolveCanonicalChatJID resolves a recipient to the JID that inbound messages
// from that contact are already filed under, so a thread does not split across
// two chat_jid values. WhatsApp files a DM under the contact's LID once their
// account is LID-migrated, so inbound rows land on <lid>@lid while a phone-based
// send stores <digits>@s.whatsapp.net: same conversation, two chat_jid values,
// and a querier reading one of them silently sees half the thread.
//
// Preferring the LID is not a behaviour change on the wire: whatsmeow's own
// SendMessage already swaps a phone destination for the LID before sending
// (send.go, via Store.LIDs.GetLIDForPN) whenever the account is LID-migrated.
// We just do the swap early enough that the JID we persist matches the one we
// sent to.
//
// Returns (canonicalJID, isRegistered, err) with the same contract as
// resolveViaIsOnWhatsApp. A recipient that already contains "@" is parsed and
// returned untouched. Any LID-lookup failure degrades to the phone JID rather
// than failing the send.
func resolveCanonicalChatJID(client *whatsmeow.Client, recipient string) (types.JID, bool, error) {
	if strings.Contains(recipient, "@") {
		jid, err := types.ParseJID(recipient)
		return jid, err == nil, err
	}
	resolved, registered, err := resolveViaIsOnWhatsApp(client, recipient)
	if err != nil || !registered {
		return resolved, registered, err
	}
	return preferLID(client, resolved), true, nil
}

// resolveMentions turns mention entries into JIDs and keeps the "@<user>"
// tokens in text in sync. A LID-addressed group expects LID mentions, so a
// bare phone is swapped for its LID there and "@<phone>" is rewritten to
// "@<lid>"; WhatsApp then renders the token as the contact's name.
func resolveMentions(client *whatsmeow.Client, chat types.JID, text string, mentions []string) (string, []string) {
	jids := make([]string, 0, len(mentions))
	for _, m := range mentions {
		m = strings.TrimPrefix(strings.TrimSpace(m), "+")
		var jid types.JID
		if strings.Contains(m, "@") {
			parsed, err := types.ParseJID(m)
			if err != nil {
				continue
			}
			jid = parsed
		} else {
			jid = types.JID{User: m, Server: types.DefaultUserServer}
			if chat.Server == types.GroupServer {
				jid = preferLID(client, jid)
			}
			if jid.User != m {
				text = strings.ReplaceAll(text, "@"+m, "@"+jid.User)
			}
		}
		if js := jid.String(); js != "" && jid.User != "" {
			jids = append(jids, js)
		}
	}
	return text, jids
}

// preferLID swaps a phone JID for the contact's LID when whatsmeow's own LID
// store already knows the mapping. Best-effort: an unmapped contact, a store
// error, or a JID that is not a phone JID returns the input unchanged.
func preferLID(client *whatsmeow.Client, jid types.JID) types.JID {
	if jid.Server != types.DefaultUserServer || client.Store == nil || client.Store.LIDs == nil {
		return jid
	}
	lid, err := client.Store.LIDs.GetLIDForPN(context.Background(), jid)
	if err != nil || lid.IsEmpty() {
		return jid
	}
	return lid
}

// authorJID is the address of a message's author, as WhatsApp itself writes it
// in a quote or a message key. Our rows keep the bare user, which is a LID in
// nearly every chat: sent as a phone number it is a number nobody has.
func authorJID(client *whatsmeow.Client, sender string) (types.JID, error) {
	jid := types.NewJID(sender, types.DefaultUserServer)
	if strings.Contains(sender, "@") {
		parsed, err := types.ParseJID(sender)
		if err != nil {
			return types.EmptyJID, err
		}
		jid = parsed.ToNonAD()
	}
	if client.Store == nil || client.Store.LIDs == nil {
		return jid, nil
	}
	if own := client.Store.LID.ToNonAD(); !own.IsEmpty() && (jid.User == own.User || client.Store.ID != nil && jid.User == client.Store.ID.User) {
		return own, nil
	}
	lid := types.NewJID(jid.User, types.HiddenUserServer)
	if pn, err := client.Store.LIDs.GetPNForLID(context.Background(), lid); err == nil && !pn.IsEmpty() {
		return lid, nil
	}
	return preferLID(client, jid), nil
}

// chatForms returns a DM chat JID in both its phone-number and LID forms,
// since rows are stored under whichever the bridge resolved at write time.
func chatForms(client *whatsmeow.Client, chat types.JID) []string {
	chat = chat.ToNonAD()
	forms := []string{chat.String()}
	if client.Store == nil || client.Store.LIDs == nil {
		return forms
	}
	var alt types.JID
	switch chat.Server {
	case types.DefaultUserServer:
		alt, _ = client.Store.LIDs.GetLIDForPN(context.Background(), chat)
	case types.HiddenUserServer:
		alt, _ = client.Store.LIDs.GetPNForLID(context.Background(), chat)
	}
	if !alt.IsEmpty() {
		forms = append(forms, alt.String())
	}
	return forms
}

// resolveViaIsOnWhatsApp queries WhatsApp for the canonical JID of a bare phone
// number. Returns (canonicalJID, isRegistered, err). A nil error with
// isRegistered=false is a definitive "this number is not on WhatsApp". A
// non-nil error means the query itself failed (network / usync) and the caller
// should decide whether to proceed optimistically.
func resolveViaIsOnWhatsApp(client *whatsmeow.Client, phone string) (types.JID, bool, error) {
	digits := strings.TrimPrefix(strings.TrimSpace(phone), "+")
	if digits == "" {
		return types.JID{}, false, fmt.Errorf("empty phone")
	}
	results, err := client.IsOnWhatsApp(context.Background(), []string{"+" + digits})
	if err != nil {
		return types.JID{}, false, err
	}
	if len(results) == 0 {
		return types.JID{}, false, nil
	}
	return results[0].JID, results[0].IsIn, nil
}

// persistOutbound records a message this bridge just sent into the messages
// table with is_from_me=true. whatsmeow does NOT echo the client's own sends
// back as events, so without this every /api/send was invisible in the DB —
// which made a "sent" log row impossible to verify against real delivery.
// Best-effort: a persistence failure never fails the send.
func persistOutbound(client *whatsmeow.Client, store *MessageStore, msgID string, chatJID types.JID, content, mediaType, filename string, upload whatsmeow.UploadResponse) {
	if store == nil || msgID == "" {
		return
	}
	var sender string
	if client.Store != nil && client.Store.ID != nil {
		sender = client.Store.ID.User
	}
	// A send is not echoed back to this client. Persist the metadata of the
	// actual upload (after any Opus conversion) in the same row as the receipt.
	location := upload.URL
	if location == "" {
		location = upload.DirectPath
	}
	if stored, err := store.StoreMessage(
		msgID, chatJID.String(), sender, content, time.Now(), true,
		mediaType, filename, location, upload.MediaKey, upload.FileSHA256, upload.FileEncSHA256, upload.FileLength,
	); err != nil {
		fmt.Printf("[send] persist outbound %s failed: %v\n", msgID, err)
	} else if !stored {
		fmt.Printf("[send] persist outbound %s refused: the ID belongs to another message\n", msgID)
	}
}

// mediaTypeLabel maps whatsmeow's MediaType to the short string the messages
// table stores for the media_type column (matches extractMediaInfo's values).
func mediaTypeLabel(mt whatsmeow.MediaType) string {
	switch mt {
	case whatsmeow.MediaImage:
		return "image"
	case whatsmeow.MediaVideo:
		return "video"
	case whatsmeow.MediaAudio:
		return "audio"
	case whatsmeow.MediaDocument:
		return "document"
	default:
		return ""
	}
}

// writeSecureTempFile writes bytes to a 0600-mode file in os.TempDir() and
// returns the path. Caller is responsible for os.Remove(). The extension is
// preserved so downstream code (e.g. future mime sniffing) can inspect it.
func writeSecureTempFile(data []byte, ext string) (string, error) {
	f, err := os.CreateTemp("", "wabridge-*"+ext)
	if err != nil {
		return "", err
	}
	path := f.Name()
	// CreateTemp sets 0600 by default on Unix, but set it explicitly in case
	// umask or the OS default differs. Must be done after CreateTemp (the
	// file already exists by then).
	if err := os.Chmod(path, 0o600); err != nil {
		f.Close()
		os.Remove(path)
		return "", err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(path)
		return "", err
	}
	if err := f.Close(); err != nil {
		os.Remove(path)
		return "", err
	}
	return path, nil
}

// Extract media info from a message
func extractMediaInfo(msg *waProto.Message) (mediaType string, filename string, url string, mediaKey []byte, fileSHA256 []byte, fileEncSHA256 []byte, fileLength uint64) {
	if msg == nil {
		return "", "", "", nil, nil, nil, 0
	}
	if img := msg.GetImageMessage(); img != nil {
		return "image", "image_" + time.Now().Format("20060102_150405") + ".jpg",
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", "video_" + time.Now().Format("20060102_150405") + ".mp4",
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}
	if aud := msg.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + time.Now().Format("20060102_150405") + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}
	if doc := msg.GetDocumentMessage(); doc != nil {
		filename := doc.GetFileName()
		if filename == "" {
			filename = "document_" + time.Now().Format("20060102_150405")
		}
		return "document", filename,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}
	if st := stickerOf(msg); st != nil {
		return "sticker", stickerFilename(st),
			st.GetURL(), st.GetMediaKey(), st.GetFileSHA256(), st.GetFileEncSHA256(), st.GetFileLength()
	}
	return cardKind(msg), "", "", nil, nil, nil, 0
}

// notifyMissedCall sends a missed call down the same webhook as an inbound
// message, so every consumer (backend log, ntfy, Grok forward) sees it without
// a second integration. Calls we placed ourselves are skipped.
func notifyMissedCall(client *whatsmeow.Client, store *MessageStore, logger waLog.Logger,
	account, webhookURL, webhookSecret, callID string, mc *MissedCall) {
	from, err := types.ParseJID(mc.FromJID)
	if err != nil {
		logger.Warnf("missed call %s: bad from_jid %q: %v", callID, mc.FromJID, err)
		return
	}
	from = from.ToNonAD()
	if client.Store != nil && client.Store.ID != nil && (from.User == client.Store.ID.User || strings.HasPrefix(mc.Creator, client.Store.ID.User+"@")) {
		return
	}
	kind := "voice"
	if mc.Media == "video" {
		kind = "video"
	}
	chatJID := from.String()
	name := GetChatName(client, store, from, chatJID, nil, from.User, logger)
	ts := mc.OfferedAt
	if ts.IsZero() {
		ts = time.Now()
	}
	fmt.Printf("[%s] ☎  missed %s call from %s (%s)\n", ts.Format("2006-01-02 15:04:05"), kind, name, from.User)
	if !mc.IsGroup {
		if err := store.StoreMissedCall(callID, chatJID, name, mc); err != nil {
			logger.Warnf("StoreMissedCall %s: %v", callID, err)
		}
	}
	fireWebhook(WebhookPayload{
		Account:    account,
		MessageID:  "call:" + callID,
		ChatJID:    chatJID,
		Sender:     from.User,
		SenderName: name,
		IsGroup:    mc.IsGroup,
		Content:    fmt.Sprintf("📞 Missed WhatsApp %s call", kind),
		Timestamp:  ts,
		Event:      "missed_call",
		CallID:     callID,
		CallMedia:  kind,
	}, webhookURL, webhookSecret)
}

// fireWebhook posts a payload to WEBHOOK_URL (best-effort, non-blocking).
func fireWebhook(payload WebhookPayload, webhookURL, webhookSecret string) {
	if webhookURL == "" {
		return
	}
	go func() {
		body, err := json.Marshal(payload)
		if err != nil {
			fmt.Printf("[webhook] marshal error: %v\n", err)
			return
		}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, webhookURL, bytes.NewReader(body))
		if err != nil {
			fmt.Printf("[webhook] new request: %v\n", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if webhookSecret != "" {
			req.Header.Set("X-Webhook-Secret", webhookSecret)
		}
		client := &http.Client{Timeout: 10 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			fmt.Printf("[webhook] POST %s: %v\n", webhookURL, err)
			return
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			fmt.Printf("[webhook] POST %s: status %d\n", webhookURL, resp.StatusCode)
		}
	}()
}

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger,
	account, webhookURL, webhookSecret string) {
	// An edit in a chat comes encrypted with the secret of the message it changes.
	// Opened, it is an ordinary edit and is handled below.
	if enc := msg.Message.GetSecretEncryptedMessage(); enc.GetSecretEncType() == waE2E.SecretEncryptedMessage_MESSAGE_EDIT {
		opened, err := client.DecryptSecretEncryptedMessage(context.Background(), msg)
		if err != nil {
			logger.Warnf("Could not open the edit of %s: %v", enc.GetTargetMessageKey().GetID(), err)
			return
		}
		msg.RawMessage = opened
		msg.UnwrapRaw()
	}

	chatJID := msg.Info.Chat.String()
	sender := msg.Info.Sender.User
	name := GetChatName(client, messageStore, msg.Info.Chat, chatJID, nil, sender, logger)

	if err := messageStore.StoreChat(chatJID, name, msg.Info.Timestamp); err != nil {
		logger.Warnf("Failed to store chat: %v", err)
	}

	// A reaction to one of OUR status posts arrives as a Message whose chat is
	// status@broadcast, carrying a ReactionMessage (not a Conversation/ExtendedText,
	// so it would otherwise fall through the empty-content guard below and be
	// silently dropped, same as any other reaction). Mirrors the Receipt handler's
	// status-view capture: chat == status@broadcast on an inbound event only
	// happens for posts we own, so no extra participant check is needed. This is
	// separate from ordinary chat-message reactions, which stay ignored.
	if reaction := msg.Message.GetReactionMessage(); reaction != nil && msg.Info.Chat.String() == "status@broadcast" {
		statusMessageID := reaction.GetKey().GetID()
		reactionEmoji := reaction.GetText()
		if err := messageStore.RecordStatusReaction(statusMessageID, sender, reactionEmoji, msg.Info.Timestamp); err != nil {
			logger.Warnf("RecordStatusReaction: %v", err)
		}
		timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
		if reactionEmoji == "" {
			fmt.Printf("[%s] ⭐ %s cleared reaction on status %s\n", timestamp, sender, statusMessageID)
		} else {
			fmt.Printf("[%s] ⭐ %s reacted %s to status %s\n", timestamp, sender, reactionEmoji, statusMessageID)
		}
		return
	}

	// A reaction on an ordinary message (theirs, or ours from our own phone).
	// Stored so a job can read approvals; otherwise it would be dropped below.
	if reaction := msg.Message.GetReactionMessage(); reaction != nil {
		target := reaction.GetKey().GetID()
		if err := messageStore.RecordMessageReaction(target, chatJID, sender, reaction.GetText(), msg.Info.Timestamp); err != nil {
			logger.Warnf("RecordMessageReaction %s: %v", target, err)
		}
		fmt.Printf("[%s] %s reacted %q to %s in %s\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"), sender, reaction.GetText(), target, chatJID)
		return
	}

	// Edits and deletes (from the guest, or from our own phone) arrive as a
	// ProtocolMessage pointing at the original message id. whatsmeow's UnwrapRaw
	// already peeled the EditedMessage wrapper (msg.IsEdit). Without this branch
	// they hit the empty-content guard below and our log keeps the stale text.
	if pm := msg.Message.GetProtocolMessage(); pm != nil {
		target := pm.GetKey().GetID()
		switch pm.GetType() {
		case waProto.ProtocolMessage_MESSAGE_EDIT:
			newText := extractTextContent(pm.GetEditedMessage())
			if err := messageStore.ApplyEdit(target, chatForms(client, msg.Info.Chat), newText, msg.Info.Timestamp, msg.Info.IsFromMe, sender); err != nil {
				logger.Warnf("ApplyEdit %s: %v", target, err)
			}
			fmt.Printf("[%s] ✏️ %s edited %s: %s\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"), sender, target, newText)
		case waProto.ProtocolMessage_REVOKE:
			if err := messageStore.MarkDeleted(target, chatForms(client, msg.Info.Chat), msg.Info.Timestamp, msg.Info.IsFromMe, sender, false); err != nil {
				logger.Warnf("MarkDeleted %s: %v", target, err)
			}
			fmt.Printf("[%s] 🗑️ %s deleted %s\n", msg.Info.Timestamp.Format("2006-01-02 15:04:05"), sender, target)
		}
		return
	}

	content := extractTextContent(msg.Message)
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(msg.Message)
	content, filename = pgText(content), pgText(filename) // The webhook's readers store them too.
	if !msg.Info.IsFromMe {
		// Whatever arrived ends "typing", once it is stored and can be read.
		defer func() {
			live.arrived(chatForms(client, msg.Info.Chat), msg.Info.IsGroup, sender, msg.Info.SenderAlt.User)
		}()
	}

	if content == "" && mediaType == "" {
		// Never silently: stickers and edits went missing this way for months.
		var kinds []string
		msg.Message.ProtoReflect().Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			if f.Name() != "messageContextInfo" && f.Name() != "senderKeyDistributionMessage" { // Keys, not a message.
				kinds = append(kinds, string(f.Name()))
			}
			return true
		})
		if len(kinds) > 0 {
			logger.Warnf("Not stored, no case for this kind: %v (%s)", kinds, msg.Info.ID)
		}
		return
	}

	stored, err := messageStore.StoreMessage(
		msg.Info.ID, chatJID, sender, content, msg.Info.Timestamp, msg.Info.IsFromMe,
		mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength,
	)
	if err != nil {
		logger.Warnf("Failed to store message: %v", err)
	} else if !stored {
		logger.Warnf("Refused a message whose ID is unusable or belongs to another sender's message: %.200q", msg.Info.ID)
		return
	}
	// Without a stored row the quoted text is unchecked, so only its ID goes out.
	q := quote{ID: pgText(extractQuote(msg.Message).ID)}
	if stored {
		if err := messageStore.SetThumbnail(msg.Info.ID, chatJID, sender, msg.Info.IsFromMe, stickerOf(msg.Message).GetPngThumbnail()); err != nil {
			logger.Warnf("SetThumbnail %s: %v", msg.Info.ID, err)
		}
		if err := messageStore.SetCard(msg.Info.ID, chatJID, sender, msg.Info.IsFromMe, cardOf(msg.Message)); err != nil {
			logger.Warnf("SetCard %s: %v", msg.Info.ID, err)
		}
		if kept, err := messageStore.SetQuote(msg.Info.ID, chatJID, sender, msg.Info.IsFromMe, extractQuote(msg.Message)); err != nil {
			logger.Warnf("SetQuote %s: %v", msg.Info.ID, err)
		} else {
			q = kept
		}
	}

	timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
	direction := "←"
	if msg.Info.IsFromMe {
		direction = "→"
	}
	if mediaType != "" {
		fmt.Printf("[%s] %s %s: [%s: %s] %s\n", timestamp, direction, sender, mediaType, filename, content)
	} else if content != "" {
		fmt.Printf("[%s] %s %s: %s\n", timestamp, direction, sender, content)
	}
	if q.ID != "" {
		fmt.Printf("    ↪ replying to %s: %s\n", q.ID, q.Text)
	}

	// Fire webhook for inbound messages only (don't echo our own sends).
	if !msg.Info.IsFromMe {
		fireWebhook(WebhookPayload{
			Account:    account,
			MessageID:  msg.Info.ID,
			ChatJID:    chatJID,
			Sender:     sender,
			SenderName: name,
			IsFromMe:   false,
			IsGroup:    msg.Info.Chat.Server == "g.us",
			Content:    content,
			MediaType:  mediaType,
			Filename:   filename,
			Timestamp:  msg.Info.Timestamp,
			quote:      q,
		}, webhookURL, webhookSecret)
	}
}

// DownloadMediaRequest represents the request body for the download media API
type DownloadMediaRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
}

// DownloadMediaResponse represents the response for the download media API
type DownloadMediaResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Filename string `json:"filename,omitempty"`
	Path     string `json:"path,omitempty"`
}

// Store additional media info in the database
func (store *MessageStore) StoreMediaInfo(id, chatJID, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	_, err := store.db.Exec(
		`UPDATE messages SET url = $1, media_key = $2, file_sha256 = $3, file_enc_sha256 = $4, file_length = $5
		 WHERE id = $6 AND chat_jid = $7`,
		url, mediaKey, fileSHA256, fileEncSHA256, fileLength, id, chatJID,
	)
	return err
}

func (store *MessageStore) UpdateMediaURL(id, chatJID, url string) error {
	_, err := store.db.Exec(`UPDATE messages SET url = $1 WHERE id = $2 AND chat_jid = $3`, url, id, chatJID)
	return err
}

func (store *MessageStore) GetMessageSource(id, chatJID string) (string, bool, error) {
	var sender string
	var isFromMe bool
	err := store.db.QueryRow(
		`SELECT sender, is_from_me FROM messages WHERE id = $1 AND chat_jid = $2`,
		id, chatJID,
	).Scan(&sender, &isFromMe)
	return sender, isFromMe, err
}

func (store *MessageStore) GetArchiveKey(id, chatJID string) (string, error) {
	var key sql.NullString
	err := store.db.QueryRow(`SELECT archive_key FROM messages WHERE id = $1 AND chat_jid = $2`, id, chatJID).Scan(&key)
	return key.String, err
}

func (store *MessageStore) StoreArchiveSuccess(id, chatJID, key, etag string) error {
	_, err := store.db.Exec(
		`UPDATE messages SET archive_key = $1, archive_etag = $2, archived_at = NOW(), archive_error = NULL WHERE id = $3 AND chat_jid = $4`,
		key, etag, id, chatJID,
	)
	return err
}

func (store *MessageStore) StoreArchiveError(id, chatJID string, archiveErr error) error {
	_, err := store.db.Exec(
		`UPDATE messages SET archive_error = $1 WHERE id = $2 AND chat_jid = $3`,
		archiveErr.Error(), id, chatJID,
	)
	return err
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (string, string, string, []byte, []byte, []byte, uint64, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64
	err := store.db.QueryRow(
		`SELECT media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length
		 FROM messages WHERE id = $1 AND chat_jid = $2`,
		id, chatJID,
	).Scan(&mediaType, &filename, &url, &mediaKey, &fileSHA256, &fileEncSHA256, &fileLength)
	return mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err
}

// StatusQuote rebuilds a status post as the QuotedMessage of a reply, from the
// stored row (media pointers and caption, or the text). Nil when not stored.
func (store *MessageStore) StatusQuote(id string) *waProto.Message {
	var content, mediaType, url string
	var mediaKey, sha, encSHA []byte
	var length uint64
	err := store.db.QueryRow(
		`SELECT COALESCE(content, ''), COALESCE(media_type, ''), COALESCE(url, ''), media_key, file_sha256, file_enc_sha256, COALESCE(file_length, 0)
		 FROM messages WHERE id = $1 AND chat_jid = 'status@broadcast'`, id,
	).Scan(&content, &mediaType, &url, &mediaKey, &sha, &encSHA, &length)
	if err != nil {
		return nil
	}
	return statusQuoteMessage(content, mediaType, url, mediaKey, sha, encSHA, length)
}

func statusQuoteMessage(content, mediaType, url string, mediaKey, sha, encSHA []byte, length uint64) *waProto.Message {
	var caption *string
	if content != "" {
		caption = proto.String(content)
	}
	switch mediaType {
	case "image":
		return &waProto.Message{ImageMessage: &waProto.ImageMessage{URL: proto.String(url), MediaKey: mediaKey,
			FileSHA256: sha, FileEncSHA256: encSHA, FileLength: proto.Uint64(length), Caption: caption}}
	case "video":
		return &waProto.Message{VideoMessage: &waProto.VideoMessage{URL: proto.String(url), MediaKey: mediaKey,
			FileSHA256: sha, FileEncSHA256: encSHA, FileLength: proto.Uint64(length), Caption: caption}}
	case "":
		if caption != nil {
			return &waProto.Message{Conversation: caption}
		}
	}
	return nil
}

// posterJID turns a status poster into a JID. A full JID is parsed as is. Bare
// digits are ambiguous (stored senders drop the server, and ~97% are LIDs), so
// they are resolved via the LID<->PN store; unknown digits are refused rather
// than guessed, since a LID read as a phone number could be a stranger.
func posterJID(s string, known func(types.JID) bool) (types.JID, error) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "+")
	if strings.Contains(s, "@") {
		jid, err := types.ParseJID(s)
		if err != nil {
			return jid, fmt.Errorf("bad participant %q: %w", s, err)
		}
		return jid.ToNonAD(), nil
	}
	for _, jid := range []types.JID{{User: s, Server: types.HiddenUserServer}, {User: s, Server: types.DefaultUserServer}} {
		if s != "" && known(jid) {
			return jid, nil
		}
	}
	return types.JID{}, fmt.Errorf("participant %q: unknown LID or phone, pass the full JID (<lid>@lid or <phone>@s.whatsapp.net)", s)
}

func clientPosterJID(client *whatsmeow.Client, s string) (types.JID, error) {
	return posterJID(s, func(jid types.JID) bool {
		var alt types.JID
		if jid.Server == types.HiddenUserServer {
			alt, _ = client.Store.LIDs.GetPNForLID(context.Background(), jid)
		} else {
			alt, _ = client.Store.LIDs.GetLIDForPN(context.Background(), jid)
		}
		return !alt.IsEmpty()
	})
}

// MediaDownloader implements the whatsmeow.DownloadableMessage interface
type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

func (d *MediaDownloader) GetDirectPath() string             { return d.DirectPath }
func (d *MediaDownloader) GetURL() string                    { return d.URL }
func (d *MediaDownloader) GetMediaKey() []byte               { return d.MediaKey }
func (d *MediaDownloader) GetFileLength() uint64             { return d.FileLength }
func (d *MediaDownloader) GetFileSHA256() []byte             { return d.FileSHA256 }
func (d *MediaDownloader) GetFileEncSHA256() []byte          { return d.FileEncSHA256 }
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType { return d.MediaType }

// downloadMedia downloads media for a message and writes it to /tmp.
// (Container is ephemeral; downloads are short-lived. For persistent media, change to S3 or similar.)
func downloadMedia(client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string) (bool, string, string, string, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64
	var err error

	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err = messageStore.GetMediaInfo(messageID, chatJID)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to find message: %v", err)
	}
	if mediaType == "" {
		return false, "", "", "", fmt.Errorf("not a media message")
	}
	if len(fileSHA256) == 0 {
		return false, "", "", "", fmt.Errorf("incomplete media information for download")
	}
	localPath := mediaCachePath(fileSHA256, filename)
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return false, "", "", "", fmt.Errorf("failed to create media directory: %v", err)
	}
	if _, err := os.Stat(localPath); err == nil {
		return true, mediaType, filename, localPath, nil
	}
	if url == "" || len(mediaKey) == 0 || len(fileEncSHA256) == 0 || fileLength == 0 {
		return false, "", "", "", fmt.Errorf("incomplete media information for download")
	}
	directPath := extractDirectPathFromURL(url)
	waMediaType, err := whatsAppMediaType(mediaType)
	if err != nil {
		return false, "", "", "", err
	}
	downloader := &MediaDownloader{
		URL: url, DirectPath: directPath, MediaKey: mediaKey,
		FileLength: fileLength, FileSHA256: fileSHA256, FileEncSHA256: fileEncSHA256,
		MediaType: waMediaType,
	}
	mediaData, err := client.Download(context.Background(), downloader)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to download media: %v", err)
	}
	if err := os.WriteFile(localPath, mediaData, 0o644); err != nil {
		return false, "", "", "", fmt.Errorf("failed to save media file: %v", err)
	}
	return true, mediaType, filename, localPath, nil
}

// fetchMediaBytes fetches + decrypts media for a message and returns it as raw bytes.
// Streams cleanly through the HTTP handler — no filesystem intermediate.
func fetchMediaBytes(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, retryCoordinator *mediaRetryCoordinator, archive mediaArchive, account, messageID, chatJID string) (mediaType, filename string, data []byte, err error) {
	mt, fn, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, metaErr := messageStore.GetMediaInfo(messageID, chatJID)
	if metaErr != nil {
		return "", "", nil, fmt.Errorf("message not found: %w", metaErr)
	}
	if mt == "" {
		return "", "", nil, fmt.Errorf("message is not a media message")
	}
	if archivedData, ok := loadArchivedMedia(ctx, archive, messageStore, messageID, chatJID); ok {
		return mt, fn, archivedData, nil
	}
	if url == "" || len(mediaKey) == 0 || len(fileSHA256) == 0 || len(fileEncSHA256) == 0 || fileLength == 0 {
		return "", "", nil, fmt.Errorf("incomplete media metadata; cannot decrypt")
	}
	wt, err := whatsAppMediaType(mt)
	if err != nil {
		return "", "", nil, err
	}
	downloader := &MediaDownloader{
		URL: url, DirectPath: extractDirectPathFromURL(url), MediaKey: mediaKey,
		FileLength: fileLength, FileSHA256: fileSHA256, FileEncSHA256: fileEncSHA256,
		MediaType: wt,
	}
	bytes, dlErr := client.Download(ctx, downloader)
	if dlErr != nil && retryCoordinator != nil && shouldRetryMediaDownload(dlErr) {
		bytes, dlErr = retryExpiredMedia(client, messageStore, retryCoordinator, messageID, chatJID, mediaKey, downloader)
	}
	if dlErr != nil {
		return "", "", nil, fmt.Errorf("decrypt/download failed: %w", dlErr)
	}
	if archive != nil && messageStore.ShouldArchive(messageID, chatJID) {
		if err := storeRecoveredMedia(ctx, archive, messageStore, account, messageID, chatJID, fn, mimeForMediaType(mt, fn), bytes); err != nil && retryCoordinator == nil {
			return "", "", nil, err // The sweep needs the failure; a viewer still gets the file.
		}
	}
	return mt, fn, bytes, nil
}

func retryExpiredMedia(client *whatsmeow.Client, messageStore *MessageStore, coordinator *mediaRetryCoordinator, messageID, chatJID string, mediaKey []byte, downloader *MediaDownloader) ([]byte, error) {
	chat, err := types.ParseJID(chatJID)
	if err != nil {
		return nil, fmt.Errorf("parse media chat JID: %w", err)
	}
	sender, isFromMe, err := messageStore.GetMessageSource(messageID, chatJID)
	if err != nil {
		return nil, fmt.Errorf("load media message source: %w", err)
	}
	senderJID := chat
	if strings.Contains(sender, "@") {
		if parsed, parseErr := types.ParseJID(sender); parseErr == nil {
			senderJID = parsed
		}
	}
	info := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat: chat, Sender: senderJID, IsFromMe: isFromMe, IsGroup: chat.Server == types.GroupServer,
		},
		ID: types.MessageID(messageID),
	}
	pending, leader := coordinator.begin(info.ID, mediaKey)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if leader {
		if err := client.SendMediaRetryReceipt(ctx, info, mediaKey); err != nil {
			coordinator.mu.Lock()
			if coordinator.pending[info.ID] == pending {
				delete(coordinator.pending, info.ID)
			}
			coordinator.mu.Unlock()
			return nil, fmt.Errorf("request media re-upload: %w", err)
		}
	}
	directPath, err := coordinator.wait(ctx, info.ID, pending)
	if err != nil {
		return nil, fmt.Errorf("wait for media re-upload: %w", err)
	}
	downloader.URL = ""
	downloader.DirectPath = directPath
	if err := messageStore.UpdateMediaURL(messageID, chatJID, directPath); err != nil {
		return nil, fmt.Errorf("persist refreshed media path: %w", err)
	}
	return client.Download(context.Background(), downloader)
}

// mimeForMediaType maps whatsmeow media types to reasonable Content-Type defaults.
// Filename extension wins when available — this is just a fallback.
func mimeForMediaType(mediaType, filename string) string {
	lower := strings.ToLower(filename)
	switch {
	case strings.HasSuffix(lower, ".pdf"):
		return "application/pdf"
	case strings.HasSuffix(lower, ".jpg"), strings.HasSuffix(lower, ".jpeg"):
		return "image/jpeg"
	case strings.HasSuffix(lower, ".png"):
		return "image/png"
	case strings.HasSuffix(lower, ".mp4"):
		return "video/mp4"
	case strings.HasSuffix(lower, ".ogg"):
		return "audio/ogg"
	case strings.HasSuffix(lower, ".webp"):
		return "image/webp"
	}
	switch mediaType {
	case "image":
		return "image/jpeg"
	case "video":
		return "video/mp4"
	case "audio":
		return "audio/ogg"
	default:
		return "application/octet-stream"
	}
}

// respondStatusResult writes a uniform JSON response for /api/status.
func respondStatusResult(w http.ResponseWriter, err error, okMsg string) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "message": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "message": okMsg})
}

// Extract direct path from a WhatsApp media URL
// extractDirectPathFromURL turns a stored mmg.whatsapp.net URL back into the
// directPath whatsmeow expects.
//
// The query string is part of the direct path and MUST be preserved: WhatsApp's
// CDN auth lives in ?ccb=&oh=&oe=&_nc_sid=, and DownloadMediaWithPath builds
// "https://" + host + directPath + "&hash=..." — it appends with &, assuming the
// path already opened a query. Stripping at "?" produced a URL with no query at
// all and every download 403'd (caught 2026-08-26; images and voice notes were
// undownloadable while text kept flowing).
func extractDirectPathFromURL(url string) string {
	parts := strings.SplitN(url, ".net/", 2)
	if len(parts) < 2 {
		return url
	}
	return "/" + parts[1]
}

// startRESTServer exposes /api/send, /api/download, /api/health.
func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, retryCoordinator *mediaRetryCoordinator, archive mediaArchive, account string, port int) {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/health", func(w http.ResponseWriter, _ *http.Request) {
		status := map[string]any{
			"status":    "ok",
			"connected": client.IsConnected(),
			"logged_in": client.IsLoggedIn(),
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	})

	mux.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req SendMessageRequest
		// Accept up to 25 MB (base64 of ~18 MB raw) — matches /api/status
		// and the backend admin proxy. Without this limit the default
		// http.Server behaviour is unbounded and callers could OOM the
		// bridge by streaming a huge body.
		if err := json.NewDecoder(io.LimitReader(r.Body, 25<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format (or body > 25MB)", http.StatusBadRequest)
			return
		}
		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}
		if req.Message == "" && req.MediaPath == "" && req.MediaBase64 == "" {
			http.Error(w, "Message, media_path, or media_base64 is required", http.StatusBadRequest)
			return
		}
		success, message, messageID := sendWhatsAppMessage(
			client,
			messageStore,
			req.Recipient, req.Message,
			req.MediaPath, req.MediaBase64,
			req.Filename, req.MimeType,
			req.Mentions,
		)
		w.Header().Set("Content-Type", "application/json")
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: success, Message: message, MessageID: messageID})
	})

	mux.HandleFunc("/api/send-sticker", handleSendSticker(client, messageStore))
	mux.HandleFunc("/api/send-card", handleSendCard(client, messageStore))
	mux.HandleFunc("/api/live", handleLive(client, waLog.Stdout("Live", "WARN", true)))

	// /api/react — react to a message with an emoji (tap-and-hold ❤️).
	// An empty "reaction" clears a previously sent reaction (whatsmeow's
	// documented remove semantics). Returns the same success/message_id shape
	// as /api/send.
	mux.HandleFunc("/api/react", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req ReactRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.ChatJID == "" || req.MessageID == "" || req.Sender == "" {
			http.Error(w, "chat_jid, message_id, and sender are required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
			return
		}
		chatJID, err := types.ParseJID(req.ChatJID)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing chat_jid: %v", err), http.StatusBadRequest)
			return
		}
		senderJID, err := authorJID(client, req.Sender)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing sender: %v", err), http.StatusBadRequest)
			return
		}

		reactionMsg := client.BuildReaction(chatJID, senderJID, req.MessageID, req.Reaction)
		resp, err := client.SendMessage(context.Background(), chatJID, reactionMsg)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error sending reaction: %v", err)})
			return
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Reaction sent", MessageID: resp.ID})
	})

	// /api/status-reply — reply to someone's status/story. This is a normal DM
	// to the poster carrying a ContextInfo that threads it to their status post
	// (StanzaID + RemoteJID "status@broadcast" + Participant). QuotedMessage is
	// rebuilt from the stored status row (media pointers and caption); a status
	// we never stored threads via StanzaID alone. Returns the same shape as /api/react.
	mux.HandleFunc("/api/status-reply", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req StatusReplyRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.Recipient == "" || req.StatusMessageID == "" || req.Participant == "" || req.Message == "" {
			http.Error(w, "recipient, status_message_id, participant, and message are required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
			return
		}

		// Resolve the poster's DM JID from the recipient digits, the same way
		// /api/send does (canonical-JID lookup, naive fallback on lookup blips).
		var dmJID types.JID
		var err error
		if strings.Contains(req.Recipient, "@") {
			dmJID, err = types.ParseJID(req.Recipient)
			if err != nil {
				http.Error(w, fmt.Sprintf("Error parsing recipient: %v", err), http.StatusBadRequest)
				return
			}
		} else {
			resolved, registered, checkErr := resolveCanonicalChatJID(client, req.Recipient)
			switch {
			case checkErr != nil:
				dmJID = types.JID{User: req.Recipient, Server: "s.whatsapp.net"}
			case !registered:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("recipient not registered on whatsapp: %s", req.Recipient)})
				return
			default:
				dmJID = resolved
			}
		}

		participantJID, err := clientPosterJID(client, req.Participant)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		ctxInfo := &waProto.ContextInfo{
			StanzaID:      proto.String(req.StatusMessageID),
			RemoteJID:     proto.String("status@broadcast"),
			Participant:   proto.String(participantJID.String()),
			QuotedMessage: messageStore.StatusQuote(req.StatusMessageID), // nil still threads via StanzaID
		}

		msg := &waProto.Message{
			ExtendedTextMessage: &waProto.ExtendedTextMessage{
				Text:        proto.String(req.Message),
				ContextInfo: ctxInfo,
			},
		}
		resp, err := client.SendMessage(context.Background(), dmJID, msg)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error sending status reply: %v", err)})
			return
		}
		// whatsmeow does not echo our own sends; mirror /api/send and persist.
		persistOutbound(client, messageStore, resp.ID, dmJID, req.Message, "", "", whatsmeow.UploadResponse{})
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Status reply sent", MessageID: resp.ID})
	})

	// /api/reply — reply to a specific earlier message in a chat, quoting it
	// (the swipe-to-reply gesture in the app). Sends an ExtendedTextMessage to
	// the chat with a ContextInfo that references the quoted message
	// (StanzaID + Participant + QuotedMessage). QuotedText is best-effort: pass
	// the original message's text so the quote renders; empty still threads via
	// StanzaID. Returns the same shape as /api/react.
	mux.HandleFunc("/api/reply", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req ReplyRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.ChatJID == "" || req.MessageID == "" || req.Sender == "" || req.Message == "" {
			http.Error(w, "chat_jid, message_id, sender, and message are required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
			return
		}
		chatJID, err := types.ParseJID(req.ChatJID)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing chat_jid: %v", err), http.StatusBadRequest)
			return
		}
		senderJID, err := authorJID(client, req.Sender)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing sender: %v", err), http.StatusBadRequest)
			return
		}

		ctxInfo := &waProto.ContextInfo{
			StanzaID:    proto.String(req.MessageID),
			Participant: proto.String(senderJID.String()),
		}
		if req.QuotedText != "" {
			ctxInfo.QuotedMessage = &waProto.Message{Conversation: proto.String(req.QuotedText)}
		}

		msg := &waProto.Message{
			ExtendedTextMessage: &waProto.ExtendedTextMessage{
				Text:        proto.String(req.Message),
				ContextInfo: ctxInfo,
			},
		}
		resp, err := client.SendMessage(context.Background(), chatJID, msg)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error sending reply: %v", err)})
			return
		}
		// whatsmeow does not echo our own sends; mirror /api/send and persist.
		persistOutbound(client, messageStore, resp.ID, chatJID, req.Message, "", "", whatsmeow.UploadResponse{})
		if _, err := messageStore.SetQuote(resp.ID, chatJID.String(), "", true, quote{ID: req.MessageID, Sender: senderJID.User, Text: req.QuotedText}); err != nil {
			fmt.Printf("[reply] persist quote %s failed: %v\n", resp.ID, err)
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Reply sent", MessageID: resp.ID})
	})

	// /api/edit — edit one of our own text messages ("Edit" in the app).
	// Same success/message_id shape as /api/send; message_id is the edit
	// stanza's id, the original message keeps its id.
	mux.HandleFunc("/api/edit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req EditRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.ChatJID == "" || req.MessageID == "" || req.Message == "" {
			http.Error(w, "chat_jid, message_id, and message are required", http.StatusBadRequest)
			return
		}
		chatJID, err := types.ParseJID(req.ChatJID)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing chat_jid: %v", err), http.StatusBadRequest)
			return
		}
		isFromMe, ts, mediaType, found, err := messageStore.GetMessageMeta(req.MessageID, chatForms(client, chatJID))
		if err != nil {
			respondStatusResult(w, fmt.Errorf("lookup message: %w", err), "")
			return
		}
		if found {
			switch {
			case !isFromMe:
				http.Error(w, "can only edit our own messages", http.StatusBadRequest)
				return
			case mediaType != "":
				http.Error(w, "only text messages can be edited", http.StatusBadRequest)
				return
			case time.Since(ts) > editWindow:
				http.Error(w, fmt.Sprintf("edit window closed: message is %s old (WhatsApp allows %s)", time.Since(ts).Round(time.Minute), editWindow), http.StatusConflict)
				return
			}
		}
		if !client.IsConnected() {
			respondStatusResult(w, fmt.Errorf("not connected to WhatsApp"), "")
			return
		}
		edit := client.BuildEdit(chatJID, req.MessageID, &waProto.Message{Conversation: proto.String(req.Message)})
		resp, err := client.SendMessage(context.Background(), chatJID, edit)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error sending edit: %v", err)})
			return
		}
		if err := messageStore.ApplyEdit(req.MessageID, chatForms(client, chatJID), req.Message, time.Now(), true, ""); err != nil {
			fmt.Printf("[edit] persist %s failed: %v\n", req.MessageID, err)
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Message edited", MessageID: resp.ID})
	})

	// /api/delete — "delete for everyone". Own messages by default; a group
	// admin can pass sender to delete someone else's. The row stays in our DB
	// with deleted_at set.
	mux.HandleFunc("/api/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req DeleteRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.ChatJID == "" || req.MessageID == "" {
			http.Error(w, "chat_jid and message_id are required", http.StatusBadRequest)
			return
		}
		chatJID, err := types.ParseJID(req.ChatJID)
		if err != nil {
			http.Error(w, fmt.Sprintf("Error parsing chat_jid: %v", err), http.StatusBadRequest)
			return
		}
		senderJID := types.EmptyJID // own message
		if req.Sender != "" {
			senderJID, err = authorJID(client, req.Sender)
			if err != nil {
				http.Error(w, fmt.Sprintf("Error parsing sender: %v", err), http.StatusBadRequest)
				return
			}
		}
		isFromMe, ts, _, found, err := messageStore.GetMessageMeta(req.MessageID, chatForms(client, chatJID))
		if err != nil {
			respondStatusResult(w, fmt.Errorf("lookup message: %w", err), "")
			return
		}
		if found {
			if !isFromMe && req.Sender == "" {
				http.Error(w, "not our message: pass sender (group admins only)", http.StatusBadRequest)
				return
			}
			if time.Since(ts) > deleteWindow {
				http.Error(w, fmt.Sprintf("delete window closed: message is %s old (WhatsApp allows ~%s)", time.Since(ts).Round(time.Hour), deleteWindow), http.StatusConflict)
				return
			}
		}
		if !client.IsConnected() {
			respondStatusResult(w, fmt.Errorf("not connected to WhatsApp"), "")
			return
		}
		resp, err := client.SendMessage(context.Background(), chatJID, client.BuildRevoke(chatJID, senderJID, req.MessageID))
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error deleting message: %v", err)})
			return
		}
		if err := messageStore.MarkDeleted(req.MessageID, chatForms(client, chatJID), time.Now(), true, "", req.Sender != ""); err != nil {
			fmt.Printf("[delete] persist %s failed: %v\n", req.MessageID, err)
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Message deleted", MessageID: resp.ID})
	})

	// /api/mark-read — turn a chat's ticks blue on the guest's side and clear
	// it from /api/unread. Never automatic: blue ticks tell the guest a human
	// read them, so only call this when one did (or a reply went out).
	// message_ids empty = every unread inbound message in the chat; sender is
	// only needed for explicit ids in a group.
	mux.HandleFunc("/api/mark-read", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ChatJID    string   `json:"chat_jid"`
			MessageIDs []string `json:"message_ids"`
			Sender     string   `json:"sender"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		chatJID, err := types.ParseJID(req.ChatJID)
		if req.ChatJID == "" || err != nil {
			http.Error(w, "valid chat_jid is required", http.StatusBadRequest)
			return
		}
		bySender := map[string][]string{req.Sender: req.MessageIDs}
		if len(req.MessageIDs) == 0 {
			if bySender, err = messageStore.UnreadInbound(chatJID.String()); err != nil {
				respondStatusResult(w, fmt.Errorf("lookup unread: %w", err), "")
				return
			}
		}
		if !client.IsConnected() {
			respondStatusResult(w, fmt.Errorf("not connected to WhatsApp"), "")
			return
		}
		now, marked := time.Now(), 0
		for sender, ids := range bySender {
			if len(ids) == 0 {
				continue
			}
			senderJID := types.EmptyJID
			if sender != "" && chatJID.Server == types.GroupServer {
				if strings.Contains(sender, "@") {
					senderJID, _ = types.ParseJID(sender)
				} else {
					senderJID = types.JID{User: sender, Server: types.DefaultUserServer}
				}
			}
			if err := client.MarkRead(context.Background(), ids, now, chatJID, senderJID); err != nil {
				respondStatusResult(w, fmt.Errorf("mark read: %w", err), "")
				return
			}
			marked += len(ids)
		}
		if err := messageStore.UpdateLastRead(chatJID.String(), now); err != nil {
			fmt.Printf("[mark-read] UpdateLastRead %s: %v\n", chatJID, err)
		}
		respondStatusResult(w, nil, fmt.Sprintf("marked %d message(s) read", marked))
	})

	// /api/last-seen?phone=<digits> (or jid=<jid>) — the contact's online state
	// and last-seen time. Subscribes to their presence, waits up to 8 s for
	// WhatsApp's reply, then answers from the presence table (also kept fresh by
	// later presence events). WhatsApp only shares last seen when the contact
	// allows it AND our own account shows its last seen: hidden either way
	// returns last_seen null with hidden=true.
	mux.HandleFunc("/api/last-seen", func(w http.ResponseWriter, r *http.Request) {
		target := r.URL.Query().Get("jid")
		if target == "" {
			target = sanitizePhone(r.URL.Query().Get("phone"))
		}
		if target == "" {
			http.Error(w, "phone or jid is required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			respondStatusResult(w, fmt.Errorf("not connected to WhatsApp"), "")
			return
		}
		jid, registered, err := resolveCanonicalChatJID(client, target)
		if err != nil || !registered {
			http.Error(w, fmt.Sprintf("not on WhatsApp: %s", target), http.StatusNotFound)
			return
		}
		forms := chatForms(client, jid)
		ch := make(chan struct{}, 1)
		presenceMu.Lock()
		for _, f := range forms {
			presenceWaiters[f] = append(presenceWaiters[f], ch)
		}
		presenceMu.Unlock()
		defer removePresenceWaiter(forms, ch)
		if err := client.SubscribePresence(r.Context(), jid); err != nil {
			respondStatusResult(w, fmt.Errorf("subscribe presence: %w", err), "")
			return
		}
		select {
		case <-ch:
		case <-time.After(8 * time.Second):
		case <-r.Context().Done():
		}
		online, lastSeen, updated, found, err := messageStore.GetPresence(forms)
		if err != nil {
			respondStatusResult(w, err, "")
			return
		}
		// as_of is when WhatsApp last told us this contact's state. WhatsApp sends
		// presence once per subscription and then only on change, so a repeat
		// lookup can be old yet still current.
		resp := map[string]any{"success": true, "jid": jid.String(), "online": online, "last_seen": lastSeen,
			"as_of": updated, "hidden": !online && lastSeen == nil}
		if !found {
			resp["message"] = "WhatsApp sent no presence: the contact or our account hides last seen"
			resp["hidden"] = true
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})

	// /api/status-react — react to someone's status/story with an emoji (the
	// status reaction bar). This is a normal reaction whose target key lives in
	// status@broadcast: the reaction chat is StatusBroadcastJID, the reacted
	// message's sender is the poster, the id is the status post id. An empty
	// "reaction" clears it. Returns the same shape as /api/react.
	mux.HandleFunc("/api/status-react", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req StatusReactRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.StatusMessageID == "" || req.Participant == "" {
			http.Error(w, "status_message_id and participant are required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: "Not connected to WhatsApp"})
			return
		}
		participantJID, err := clientPosterJID(client, req.Participant)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Official clients view a status before reacting, which sends the read
		// receipt (read-self when our read receipts are off) to the poster.
		if req.Reaction != "" {
			if err := client.MarkRead(context.Background(), []types.MessageID{req.StatusMessageID}, time.Now(),
				types.StatusBroadcastJID, participantJID); err != nil {
				respondStatusResult(w, fmt.Errorf("mark status read: %w", err), "")
				return
			}
		}

		reactionMsg := client.BuildReaction(types.StatusBroadcastJID, participantJID, req.StatusMessageID, req.Reaction)
		// Only the poster and our own devices, never the whole status audience.
		resp, err := client.SendMessage(context.Background(), types.StatusBroadcastJID, reactionMsg,
			whatsmeow.SendRequestExtra{StatusRecipients: []types.JID{participantJID.ToNonAD()}})
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: false, Message: fmt.Sprintf("Error sending status reaction: %v", err)})
			return
		}
		// Our own reactions to others' statuses share status_reactions, keyed by their
		// status id with us as reactor (daily caps count these rows).
		if err := messageStore.RecordStatusReaction(req.StatusMessageID, client.Store.ID.User, req.Reaction, time.Now()); err != nil {
			fmt.Printf("[status-react] persist %s: %v\n", req.StatusMessageID, err)
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Status reaction sent", MessageID: resp.ID})
	})

	// /api/statuses?limit=N — recent statuses others posted, from our own
	// message store. Read-only. Default 30, cap 100.
	mux.HandleFunc("/api/statuses", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		limit := 30
		if l := strings.TrimSpace(r.URL.Query().Get("limit")); l != "" {
			if n, err := strconv.Atoi(l); err == nil && n > 0 {
				limit = n
			}
		}
		if limit > 100 {
			limit = 100
		}
		statuses, err := messageStore.GetStatuses(limit)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"statuses": statuses})
	})

	// /api/status-views?message_id=<id> — viewers of our statuses, newest first.
	// With message_id: that post's viewers. Without: latest 100 rows overall.
	// Read-only. Capture is forward-only (see the Receipt handler).
	mux.HandleFunc("/api/status-views", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		messageID := strings.TrimSpace(r.URL.Query().Get("message_id"))
		views, err := messageStore.GetStatusViews(messageID, 100)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"viewers": views})
	})

	// /api/status-reactions?message_id=<id> — reactions to one of our status
	// posts, newest first. Read-only. Capture is forward-only (see handleMessage).
	mux.HandleFunc("/api/status-reactions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		messageID := strings.TrimSpace(r.URL.Query().Get("message_id"))
		reactions, err := messageStore.GetStatusReactions(messageID, 100)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"reactions": reactions})
	})

	// /api/unread — genuinely unread messages per 1:1 chat (groups and status
	// excluded), computed against last_read_at synced from read receipts on
	// any of the user's linked devices, not an arbitrary query-time cutoff.

	// /api/history-backfill?max=100&offset=0&count=100 — ask the phone for
	// on-demand history on a window of DM chats (for recovering missing
	// from_me / outbound rows). Runs async; returns how many requests were queued.
	mux.HandleFunc("/api/history-backfill", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		maxChats := 100
		offset := 0
		msgCount := 100
		if v := r.URL.Query().Get("max"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				maxChats = n
			}
		}
		if v := r.URL.Query().Get("offset"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				offset = n
			}
		}
		if v := r.URL.Query().Get("count"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				msgCount = n
			}
		}
		if !client.IsConnected() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "not connected"})
			return
		}
		go func() {
			n := requestRecentHistoryBackfill(client, messageStore, client.Log, maxChats, offset, msgCount)
			client.Log.Infof("history-backfill endpoint finished: requested=%d", n)
		}()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":     true,
			"queued": true,
			"max":    maxChats,
			"offset": offset,
			"count":  msgCount,
		})
	})

	mux.HandleFunc("/api/unread", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		unread, err := messageStore.GetUnreadChats()
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(unread)
	})

	// /api/check?phone=<E.164 digits, optional leading +>
	// Authoritative "is this number on WhatsApp?" probe. Backs the intake
	// dispatcher's pre-flight reachability gate so a not-yet-reachable number
	// defers (and alerts a human) instead of burning its single idempotent
	// send attempt on a message nobody receives.
	mux.HandleFunc("/api/check", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		phone := strings.TrimSpace(r.URL.Query().Get("phone"))
		if phone == "" {
			http.Error(w, "phone query param required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			// 503 → callers treat as "can't answer authoritatively", proceed optimistically.
			http.Error(w, "Not connected to WhatsApp", http.StatusServiceUnavailable)
			return
		}
		resolved, registered, err := resolveViaIsOnWhatsApp(client, phone)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			// 502 → not a registration answer, just a failed query. Callers
			// proceed optimistically and let the send surface the real status.
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"on_whatsapp": false, "error": err.Error()})
			return
		}
		jidStr := ""
		if registered {
			jidStr = resolved.String()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"on_whatsapp": registered,
			"jid":         jidStr,
			"input":       phone,
		})
	})

	// /api/media?message_id=...&chat_jid=...
	// Streams decrypted media bytes back. Replaces /api/download for callers
	// that want the file content inline (e.g. backend admin proxy).
	mux.HandleFunc("/api/media", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		msgID := r.URL.Query().Get("message_id")
		chatJID := r.URL.Query().Get("chat_jid")
		if msgID == "" || chatJID == "" {
			http.Error(w, "message_id and chat_jid required", http.StatusBadRequest)
			return
		}
		if png := messageStore.Thumbnail(msgID, chatJID); png != nil {
			w.Header().Set("Content-Type", "image/png") // A vector sticker: its still picture.
			_, _ = w.Write(png)
			return
		}
		mediaType, filename, data, err := fetchMediaBytes(context.Background(), client, messageStore, retryCoordinator, archive, account, msgID, chatJID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", mimeForMediaType(mediaType, filename))
		w.Header().Set("Content-Disposition", fmt.Sprintf(`inline; filename="%s"`, filename))
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	})

	// /api/profile-photo?phone=<E.164 digits, optional leading +>
	// Fetches a WhatsApp user's profile picture and streams the JPEG bytes
	// back. Resolves phone -> JID the same way /api/check does. If the user
	// has no profile picture set, responds 200 with {"has_photo": false}
	// instead of an error.
	mux.HandleFunc("/api/profile-photo", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		phone := strings.TrimSpace(r.URL.Query().Get("phone"))
		if phone == "" {
			http.Error(w, "phone query param required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			http.Error(w, "Not connected to WhatsApp", http.StatusServiceUnavailable)
			return
		}
		jid, registered, err := resolveViaIsOnWhatsApp(client, phone)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if !registered {
			http.Error(w, "phone is not on WhatsApp", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		info, err := client.GetProfilePictureInfo(context.Background(), jid, &whatsmeow.GetProfilePictureParams{})
		if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) {
			_ = json.NewEncoder(w).Encode(map[string]any{"has_photo": false})
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		if info == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"has_photo": false})
			return
		}
		resp, err := http.Get(info.URL)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
			return
		}
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	})

	// /api/status — post to the user's WhatsApp status (24h stories).
	// Body:
	//   Text-only:      {"message": "text"}
	//   Image status:   {"media_type": "image", "media_base64": "...", "message": "caption (optional)"}
	//   Video status:   {"media_type": "video", "media_base64": "...", "message": "caption (optional)"}
	//
	// Body size limit: 20 MB (post-base64). WhatsApp limits status videos to ~30s / ~16 MB.
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Message     string `json:"message"`
			MediaType   string `json:"media_type"`   // "image" | "video" | ""
			MediaBase64 string `json:"media_base64"` // raw bytes, base64-encoded
			MimeType    string `json:"mime_type"`    // optional override (e.g. "video/mp4")
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 25<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid JSON (or body > 25MB)", http.StatusBadRequest)
			return
		}
		if req.MediaBase64 == "" && strings.TrimSpace(req.Message) == "" {
			http.Error(w, "message or media_base64 required", http.StatusBadRequest)
			return
		}
		if !client.IsConnected() {
			http.Error(w, "Not connected to WhatsApp", http.StatusServiceUnavailable)
			return
		}
		// Privacy guard: refuse to post if anyone on the "my contacts except" list
		// would still receive it (LID vs phone-number mismatch in the contact store).
		if rep, err := statusRecipientReport(r.Context(), client); err != nil || len(rep.Leaked) > 0 || rep.Unverifiable > 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "error": "status privacy check failed; nothing posted", "detail": fmt.Sprint(err), "report": rep})
			return
		}

		// Text-only path
		if req.MediaBase64 == "" {
			msg := &waProto.Message{Conversation: proto.String(req.Message)}
			sendStatusAsync(w, client, msg, "text")
			return
		}

		// Media path — decode, upload to WA CDN, wrap in Image/Video message.
		mediaBytes, err := base64.StdEncoding.DecodeString(req.MediaBase64)
		if err != nil {
			http.Error(w, "media_base64 is not valid base64", http.StatusBadRequest)
			return
		}
		mediaType := strings.ToLower(strings.TrimSpace(req.MediaType))
		if mediaType != "image" && mediaType != "video" {
			http.Error(w, `media_type must be "image" or "video"`, http.StatusBadRequest)
			return
		}
		mime := strings.TrimSpace(req.MimeType)
		if mime == "" {
			if mediaType == "image" {
				mime = "image/jpeg"
			} else {
				mime = "video/mp4"
			}
		}
		var waType whatsmeow.MediaType
		if mediaType == "image" {
			waType = whatsmeow.MediaImage
		} else {
			waType = whatsmeow.MediaVideo
		}
		up, err := client.Upload(context.Background(), mediaBytes, waType)
		if err != nil {
			respondStatusResult(w, fmt.Errorf("upload: %w", err), "")
			return
		}
		// Without a thumbnail the status ring and viewer show a blank tile.
		thumb, width, height, secs := mediaPreview(mediaBytes, mediaType == "video")
		msg := &waProto.Message{}
		switch mediaType {
		case "image":
			msg.ImageMessage = &waProto.ImageMessage{
				Caption: proto.String(req.Message), Mimetype: proto.String(mime),
				URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
				FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				JPEGThumbnail: thumb, Width: optU32(width), Height: optU32(height),
				ContextInfo: shareableStatus(),
			}
		case "video":
			msg.VideoMessage = &waProto.VideoMessage{
				Caption: proto.String(req.Message), Mimetype: proto.String(mime),
				URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
				FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
				JPEGThumbnail: thumb, Width: optU32(width), Height: optU32(height), Seconds: optU32(secs),
				ContextInfo: shareableStatus(),
			}
		}
		sendStatusAsync(w, client, msg, fmt.Sprintf("%s, %d bytes", mediaType, len(mediaBytes)))
	})

	// /api/status/result?id=... — outcome of an async status send: pending | sent | failed.
	mux.HandleFunc("/api/status/result", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusResult(r.URL.Query().Get("id")))
	})

	// /api/status/delete — delete one of our statuses for everyone. Body: {"message_id": "..."}
	mux.HandleFunc("/api/status/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			MessageID string `json:"message_id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil || req.MessageID == "" {
			http.Error(w, "message_id required", http.StatusBadRequest)
			return
		}
		// A revoke goes to the same ~1850 recipients, so it is async too.
		sendStatusAsync(w, client, client.BuildRevoke(types.StatusBroadcastJID, types.EmptyJID, req.MessageID), "delete "+req.MessageID)
	})

	// /api/status/recipients — dry run: who a status would reach right now, and
	// whether anyone on the privacy exclude list leaks through. Posts nothing.
	mux.HandleFunc("/api/status/recipients", func(w http.ResponseWriter, r *http.Request) {
		if !client.IsConnected() {
			http.Error(w, "Not connected to WhatsApp", http.StatusServiceUnavailable)
			return
		}
		rep, err := statusRecipientReport(r.Context(), client)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"report": rep, "error": fmt.Sprint(err)})
	})

	mux.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}
		success, mediaType, filename, path, err := downloadMedia(client, messageStore, req.MessageID, req.ChatJID)
		w.Header().Set("Content-Type", "application/json")
		if !success || err != nil {
			errMsg := "Unknown error"
			if err != nil {
				errMsg = err.Error()
			}
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(DownloadMediaResponse{Success: false, Message: fmt.Sprintf("Failed to download media: %s", errMsg)})
			return
		}
		_ = json.NewEncoder(w).Encode(DownloadMediaResponse{
			Success: true, Message: fmt.Sprintf("Successfully downloaded %s media", mediaType),
			Filename: filename, Path: path,
		})
	})

	serverAddr := fmt.Sprintf(":%d", port)
	fmt.Printf("REST API server listening on %s\n", serverAddr)
	go func() {
		if err := http.ListenAndServe(serverAddr, publicGuard(mux)); err != nil {
			fmt.Printf("REST API server error: %v\n", err)
		}
	}()
}

func main() {
	logger := waLog.Stdout("Client", "INFO", true)
	dbLog := waLog.Stdout("Database", "INFO", true)

	// Required: Postgres DSN with search_path scoping the schema for THIS bridge.
	// Example: postgres://user:pass@host:5432/db?search_path=whatsapp_vita&sslmode=disable
	dsn := requireEnv("DATABASE_URL")

	// Account label (e.g. "vita", "cm", "hk") — included in webhook payloads so the receiver knows which bridge sent it.
	account := envOrDefault("ACCOUNT", "default")

	// Optional webhook for inbound messages.
	webhookURL := os.Getenv("WEBHOOK_URL")
	webhookSecret := os.Getenv("WEBHOOK_SECRET")

	// Optional: if set, pair via 8-char pairing code instead of QR.
	// Set to the phone number in international format (digits only, no +), e.g. "237659099178".
	// More reliable than QR because it's immune to terminal/log unicode corruption.
	pairPhone := sanitizePhone(os.Getenv("PAIR_PHONE"))

	port, err := strconv.Atoi(envOrDefault("PORT", "8080"))
	if err != nil {
		logger.Errorf("invalid PORT: %v", err)
		return
	}

	logger.Infof("Starting WhatsApp bridge: account=%s port=%d webhook=%v", account, port, webhookURL != "")

	// whatsmeow session/state lives in the same Postgres schema (whatsmeow_* tables).
	container, err := sqlstore.New(context.Background(), "postgres", dsn, dbLog)
	if err != nil {
		logger.Errorf("Failed to connect whatsmeow store: %v", err)
		return
	}

	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Ask the phone to honour on-demand history sync (needed for backfill of
	// messages sent from the phone that this companion never saw live).
	if store.DeviceProps != nil && store.DeviceProps.HistorySyncConfig != nil {
		store.DeviceProps.HistorySyncConfig.OnDemandReady = proto.Bool(true)
		store.DeviceProps.HistorySyncConfig.CompleteOnDemandReady = proto.Bool(true)
	}

	refreshWAVersion(logger)
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}
	keepSentMessagesForRetry(client)

	messageStore, err := NewMessageStore(dsn)
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()
	retryCoordinator := newMediaRetryCoordinator()
	archive, err := newMediaArchiveFromEnv(context.Background())
	if err != nil {
		logger.Errorf("Failed to initialize R2 media archive: %v", err)
		return
	}
	if archive == nil {
		logger.Infof("R2 media archive disabled")
	} else {
		logger.Infof("R2 media archive enabled")
		go runArchiveSweep(context.Background(), client, messageStore, archive, account, logger)
	}

	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			handleMessage(client, messageStore, v, logger, account, webhookURL, webhookSecret)
		case *events.HistorySync:
			handleHistorySync(client, messageStore, v, logger)
		case *events.MediaRetry:
			if !retryCoordinator.deliver(v) {
				if err := persistLateMediaRetry(messageStore, v); err != nil {
					logger.Warnf("Late media retry for %s not saved: %v", v.MessageID, err)
				} else {
					logger.Infof("Saved late media retry for %s; next fetch will download it", v.MessageID)
				}
			}
		case *events.Connected:
			logger.Infof("✓ Connected to WhatsApp")
			// Advertise available so the phone fans out our own sends to this companion.
			if err := client.SendPresence(context.Background(), types.PresenceAvailable); err != nil {
				logger.Warnf("SendPresence(available): %v", err)
			}
			live.reset()
			if n, err := messageStore.BackfillMissedCalls([]string{client.Store.ID.User, client.Store.LID.User}); err != nil {
				logger.Warnf("BackfillMissedCalls: %v", err)
			} else if n > 0 {
				logger.Infof("Added %d earlier missed calls to their chats", n)
			}
		case *events.OfflineSyncCompleted:
			logger.Infof("Offline sync completed — requesting phone history backfill for recent chats")
			go requestRecentHistoryBackfill(client, messageStore, logger, 100, 0, 100)
		case *events.UndecryptableMessage:
			// Phone-originated IsFromMe copies can arrive undecryptable/unavailable on
			// companions. Log the gap; whatsmeow already requests a retry.
			if v.Info.IsFromMe {
				logger.Warnf("Undecryptable own message id=%s chat=%s unavailable=%v type=%v",
					v.Info.ID, v.Info.Chat, v.IsUnavailable, v.UnavailableType)
			}
		case *events.PairSuccess:
			logger.Infof("✓ Paired successfully (device: %s)", v.ID.String())
		case *events.Disconnected:
			// whatsmeow's own auto-reconnect handles the common case, but it
			// gives up silently on some stream errors and the process then sits
			// alive-but-deaf forever (all three bridges did, 2026-08-24 22:20,
			// noticed a day later). reconnectWatchdog is the backstop; this
			// event only exists so the outage is visible in the logs.
			logger.Warnf("Disconnected from WhatsApp — watchdog will redial")
			live.reset()
		case *events.LoggedOut:
			logger.Warnf("Device logged out (reason: %v). Restart bridge or wait for auto-reconnect.", v.Reason)
		case *events.CallOffer:
			// 1:1 incoming call.
			if err := messageStore.RecordCallOffer(
				v.CallID, v.From.String(), v.CallCreator.String(),
				callMedia(v.Data), v.RemotePlatform, v.RemoteVersion, false, v.Timestamp,
			); err != nil {
				logger.Warnf("RecordCallOffer: %v", err)
			}
			fmt.Printf("[%s] ☎  call offer from %s (id=%s)\n", v.Timestamp.Format("2006-01-02 15:04:05"), v.From.User, v.CallID)
		case *events.CallOfferNotice:
			// Fires for group calls or when the device was offline at the time
			// of a 1:1 offer. Carries Media ("audio"|"video") and Type ("group").
			isGroup := v.Type == "group"
			if err := messageStore.RecordCallOffer(
				v.CallID, v.From.String(), v.CallCreator.String(),
				v.Media, "", "", isGroup, v.Timestamp,
			); err != nil {
				logger.Warnf("RecordCallOffer (notice): %v", err)
			}
			fmt.Printf("[%s] ☎  call notice (%s%s) from %s (id=%s)\n",
				v.Timestamp.Format("2006-01-02 15:04:05"), v.Media, map[bool]string{true: ", group", false: ""}[isGroup], v.From.User, v.CallID)
		case *events.CallAccept:
			if err := messageStore.RecordCallAccept(v.CallID, v.Timestamp); err != nil {
				logger.Warnf("RecordCallAccept: %v", err)
			}
		case *events.CallReject:
			if err := messageStore.RecordCallReject(v.CallID, v.Timestamp); err != nil {
				logger.Warnf("RecordCallReject: %v", err)
			}
		case *events.CallTerminate:
			missed, err := messageStore.RecordCallTerminate(v.CallID, v.Reason, v.Timestamp)
			if err != nil {
				logger.Warnf("RecordCallTerminate: %v", err)
			}
			if missed != nil {
				notifyMissedCall(client, messageStore, logger, account, webhookURL, webhookSecret, v.CallID, missed)
			}
			fmt.Printf("[%s] ☎  call terminated (id=%s reason=%s)\n", v.Timestamp.Format("2006-01-02 15:04:05"), v.CallID, v.Reason)
		case *events.Presence:
			jid := v.From.ToNonAD().String()
			if err := messageStore.RecordPresence(jid, !v.Unavailable, v.LastSeen); err != nil {
				logger.Warnf("RecordPresence: %v", err)
			}
			notifyPresence(jid)
			live.seen(jid, !v.Unavailable, v.LastSeen)
		case *events.ChatPresence:
			recordTyping(client, v)
		case *events.Receipt:
			// A read/played receipt in status@broadcast from someone else means they
			// viewed OUR status (see isStatusView). Capture is forward-only.
			if isStatusView(v) {
				viewer := v.MessageSource.Sender.String()
				for _, mid := range v.MessageIDs {
					if err := messageStore.RecordStatusView(mid, viewer, v.Timestamp); err != nil {
						logger.Warnf("RecordStatusView: %v", err)
					}
				}
			} else if !v.MessageSource.IsFromMe && v.MessageSource.Chat.String() != "status@broadcast" {
				// The other side's ticks on messages we sent.
				if err := messageStore.RecordReceipt(v.MessageIDs, chatForms(client, v.MessageSource.Chat), v.Type, v.Timestamp); err != nil {
					logger.Warnf("RecordReceipt: %v", err)
				}
			} else if v.MessageSource.IsFromMe && v.MessageSource.Chat.String() != "status@broadcast" &&
				(v.Type == types.ReceiptTypeRead || v.Type == types.ReceiptTypeReadSelf ||
					v.Type == types.ReceiptTypePlayed || v.Type == types.ReceiptTypePlayedSelf) {
				// IsFromMe here means the receipt itself was sent by us (i.e. one of
				// our own linked devices), not that we sent the message being read —
				// this is the multi-device "chat marked read elsewhere" sync signal.
				if err := messageStore.UpdateLastRead(v.MessageSource.Chat.String(), v.Timestamp); err != nil {
					logger.Warnf("UpdateLastRead: %v", err)
				}
			}
		}
	})

	// Start REST server up-front so /api/health responds during pairing.
	startRESTServer(client, messageStore, retryCoordinator, archive, account, port)

	// whatsmeow has a strict rule: GetQRChannel must be called BEFORE Connect.
	// So we split three code paths:
	//   1. Already paired (Store.ID != nil) → Connect only.
	//   2. Unpaired + PAIR_PHONE set          → Connect then pairingCodeLoop.
	//   3. Unpaired + no PAIR_PHONE            → qrPairingLoop owns Connect lifecycle.
	if client.Store.ID != nil {
		logger.Infof("Existing session found (device: %s) — reconnecting", client.Store.ID.String())
		if err := client.Connect(); err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
	} else if pairPhone != "" {
		if err := client.Connect(); err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		go pairingCodeLoop(client, pairPhone, logger)
	} else {
		go qrPairingLoop(client, logger)
	}

	go reconnectWatchdog(client, logger)

	fmt.Println("Bridge is running. Ctrl+C to exit.")
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)
	<-exitChan

	fmt.Println("Disconnecting...")
	client.Disconnect()
}

// reconnectWatchdog redials whenever the socket is down but the device is
// still paired.
//
// whatsmeow auto-reconnects internally, but not from every failure: on
// 2026-08-24 all three bridges dropped within 20 minutes of each other and
// none came back. The process stayed up and /api/health kept answering, so
// nothing looked broken while inbound messages silently stopped for a day.
// Connect() is safe to call when already connected (returns
// ErrAlreadyConnected), and is a no-op worth retrying otherwise.
// refreshWAVersion pins the client to web.whatsapp.com's current revision.
// The vendored default goes stale and WhatsApp then refuses every connect with 405.
func refreshWAVersion(logger waLog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	ver, err := whatsmeow.GetLatestVersion(ctx, nil)
	if err != nil {
		logger.Warnf("WA version refresh failed, keeping %s: %v", store.GetWAVersion().String(), err)
		return
	}
	if *ver != store.GetWAVersion() {
		logger.Infof("WA version %s -> %s", store.GetWAVersion().String(), ver.String())
		store.SetWAVersion(*ver)
	}
}

func reconnectWatchdog(client *whatsmeow.Client, logger waLog.Logger) {
	const interval = 60 * time.Second
	for {
		time.Sleep(interval)
		if client.Store.ID == nil || client.IsConnected() {
			continue
		}
		logger.Warnf("watchdog: socket down, redialing")
		refreshWAVersion(logger)
		if err := client.Connect(); err != nil && err != whatsmeow.ErrAlreadyConnected {
			logger.Errorf("watchdog: reconnect failed: %v", err)
		}
	}
}

// sanitizePhone keeps only digits (strips +, spaces, dashes).
func sanitizePhone(raw string) string {
	var out []rune
	for _, r := range raw {
		if r >= '0' && r <= '9' {
			out = append(out, r)
		}
	}
	return string(out)
}

// pairingCodeLoop requests a fresh pairing code until paired.
//
// Backoff policy matters: WhatsApp rate-limits PairPhone aggressively (429
// rate-overlimit after ~3 consecutive calls). On any error, we use
// exponential backoff capped at 15 minutes. On success we sleep 55s (code
// rotates every ~60s).
func pairingCodeLoop(client *whatsmeow.Client, phone string, logger waLog.Logger) {
	errorBackoff := 60 * time.Second
	const maxBackoff = 15 * time.Minute
	for {
		if client.IsLoggedIn() {
			return
		}
		code, err := client.PairPhone(context.Background(), phone, true, whatsmeow.PairClientChrome, "Vita Resort Bridge")
		if err != nil {
			logger.Warnf("PairPhone failed: %v — retrying in %v", err, errorBackoff)
			time.Sleep(errorBackoff)
			errorBackoff *= 2
			if errorBackoff > maxBackoff {
				errorBackoff = maxBackoff
			}
			continue
		}
		errorBackoff = 60 * time.Second // reset on success
		fmt.Println("")
		fmt.Println("╔══════════════════════════════════════════════════════╗")
		fmt.Printf("║  PAIRING CODE: %-36s  ║\n", code)
		fmt.Println("╠══════════════════════════════════════════════════════╣")
		fmt.Println("║  On your phone:                                      ║")
		fmt.Println("║    WhatsApp → Settings → Linked Devices              ║")
		fmt.Println("║      → Link a Device                                 ║")
		fmt.Println("║      → Link with phone number instead                ║")
		fmt.Println("║      → enter the code above                          ║")
		fmt.Println("╚══════════════════════════════════════════════════════╝")
		fmt.Println("")
		// Code lasts ~60s. Sleep 55s then regenerate if still unpaired.
		time.Sleep(55 * time.Second)
	}
}

// qrPairingLoop owns the full connect/pair lifecycle for QR-based pairing.
//
// whatsmeow requires GetQRChannel to be called BEFORE Connect, and a channel
// only produces codes for ~3 minutes total before closing. To offer unlimited
// scan attempts, we repeat: (GetQRChannel → Connect → drain → Disconnect).
//
// Exits when IsLoggedIn is true (paired successfully). The main goroutine
// stays blocked on the signal channel, so the container lives indefinitely.
func qrPairingLoop(client *whatsmeow.Client, logger waLog.Logger) {
	for {
		if client.IsLoggedIn() {
			return
		}
		qrChan, err := client.GetQRChannel(context.Background())
		if err != nil {
			logger.Warnf("GetQRChannel failed: %v — retrying in 15s", err)
			time.Sleep(15 * time.Second)
			continue
		}
		if err := client.Connect(); err != nil {
			logger.Warnf("Connect failed: %v — retrying in 15s", err)
			time.Sleep(15 * time.Second)
			continue
		}
		// Throttle QR prints — whatsmeow emits a fresh code every ~20s, but
		// each code stays valid for ~60s, so printing every rotation just
		// scrolls your terminal faster than you can scan. One print per 45s
		// gives a comfortable window: user always has a valid QR on screen
		// without getting a new one pushed before they finish scanning.
		var lastPrint time.Time
		for evt := range qrChan {
			switch evt.Event {
			case "code":
				if !lastPrint.IsZero() && time.Since(lastPrint) < 45*time.Second {
					continue
				}
				lastPrint = time.Now()
				fmt.Println("")
				fmt.Println("=========== SCAN THIS QR CODE WITH YOUR WHATSAPP APP ===========")
				// Half-block: ~half the height/width of Generate(). Compact but
				// requires a terminal that renders ▀▄█ at 1:1 cell width.
				qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
				fmt.Println("================================================================")
				fmt.Println("If the QR above looks corrupted in your terminal, paste the")
				fmt.Println("text below into https://qrcode.show or any QR generator:")
				fmt.Println("")
				fmt.Println(evt.Code)
				fmt.Println("")
				fmt.Println("(next QR in ~45s if this one isn't scanned)")
				fmt.Println("")
			case "success":
				return
			}
		}
		// Channel closed (codes exhausted). Disconnect before re-requesting a
		// fresh channel; whatsmeow requires the client to be in the right
		// state for GetQRChannel to work again.
		client.Disconnect()
		time.Sleep(5 * time.Second)
	}
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	var existingName string
	err := messageStore.db.QueryRow(`SELECT name FROM chats WHERE jid = $1`, chatJID).Scan(&existingName)
	if err == nil && existingName != "" {
		return existingName
	}

	var name string
	if jid.Server == "g.us" {
		if conversation != nil {
			var displayName, convName *string
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}
		if name == "" {
			groupInfo, err := client.GetGroupInfo(context.Background(), jid)
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				name = fmt.Sprintf("Group %s", jid.User)
			}
		}
	} else {
		contact, err := client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.FullName != "" {
			name = contact.FullName
		} else if sender != "" {
			name = sender
		} else {
			name = jid.User
		}
	}
	return name
}

// requestRecentHistoryBackfill asks the phone for recent history on DM chats.
// Companion devices sometimes stop receiving live IsFromMe copies of messages
// sent from the phone; on-demand history still recovers those rows when the
// phone is online. Best-effort and rate-limited.
//
// maxChats/offset select a window of chats ordered by last_message_time DESC.
// msgCount is how many messages before the latest anchor to request (WhatsApp
// typically caps around 50–100).
func requestRecentHistoryBackfill(client *whatsmeow.Client, messageStore *MessageStore, logger waLog.Logger, maxChats, offset, msgCount int) int {
	if client == nil || messageStore == nil || !client.IsConnected() {
		return 0
	}
	if maxChats <= 0 {
		maxChats = 25
	}
	if offset < 0 {
		offset = 0
	}
	if msgCount <= 0 {
		msgCount = 50
	}
	if msgCount > 100 {
		msgCount = 100
	}
	chats, err := messageStore.GetChats()
	if err != nil {
		logger.Warnf("history backfill: list chats: %v", err)
		return 0
	}
	type chatTS struct {
		jid string
		ts  time.Time
	}
	ranked := make([]chatTS, 0, len(chats))
	for jid, ts := range chats {
		if jid == "" || jid == "status@broadcast" || strings.HasSuffix(jid, "@g.us") {
			continue
		}
		ranked = append(ranked, chatTS{jid: jid, ts: ts})
	}
	sort.Slice(ranked, func(i, j int) bool { return ranked[i].ts.After(ranked[j].ts) })
	if offset >= len(ranked) {
		logger.Infof("history backfill: offset %d past end (%d chats)", offset, len(ranked))
		return 0
	}
	ranked = ranked[offset:]
	if len(ranked) > maxChats {
		ranked = ranked[:maxChats]
	}
	requested := 0
	for _, c := range ranked {
		id, isFromMe, msgTS, err := messageStore.GetLatestMessageAnchor(c.jid)
		if err != nil || id == "" {
			continue
		}
		chatJID, err := types.ParseJID(c.jid)
		if err != nil {
			continue
		}
		info := &types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chatJID, IsFromMe: isFromMe},
			ID:            id,
			Timestamp:     msgTS,
		}
		msg := client.BuildHistorySyncRequest(info, msgCount)
		if _, err := client.SendPeerMessage(context.Background(), msg); err != nil {
			logger.Warnf("history backfill %s: %v", c.jid, err)
			continue
		}
		requested++
		time.Sleep(300 * time.Millisecond)
	}
	logger.Infof("Requested on-demand history backfill for %d chats (offset=%d max=%d count=%d)", requested, offset, maxChats, msgCount)
	return requested
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	fmt.Printf("Received history sync event with %d conversations\n", len(historySync.Data.Conversations))

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		if conversation.ID == nil {
			continue
		}
		chatJID := *conversation.ID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			continue
		}
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)
		messages := conversation.Messages
		if len(messages) == 0 {
			continue
		}
		latestMsg := messages[0]
		if latestMsg == nil || latestMsg.Message == nil {
			continue
		}
		timestamp := time.Time{}
		if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
			timestamp = time.Unix(int64(ts), 0)
		} else {
			continue
		}
		messageStore.StoreChat(chatJID, name, timestamp)
		forms := chatForms(client, jid)

		for _, msg := range messages {
			if msg == nil || msg.Message == nil {
				continue
			}
			content := extractTextContent(msg.Message.Message)
			var mediaType, filename, url string
			var mediaKey, fileSHA256, fileEncSHA256 []byte
			var fileLength uint64
			if msg.Message.Message != nil {
				mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength = extractMediaInfo(msg.Message.Message)
			}
			if content == "" && mediaType == "" {
				continue
			}
			isFromMe := msg.Message.GetKey().GetFromMe()
			sender := historyAuthor(jid, msg.Message)
			if isFromMe {
				sender = client.Store.ID.User
			}
			msgID := ""
			if msg.Message.Key != nil && msg.Message.Key.ID != nil {
				msgID = *msg.Message.Key.ID
			}
			ts := time.Time{}
			if t := msg.Message.GetMessageTimestamp(); t != 0 {
				ts = time.Unix(int64(t), 0)
			} else {
				continue
			}
			// The phone files a chat under one address, we may have filed the live
			// message under the other. A second row shows up as a double.
			if messageStore.StoredUnderOther(msgID, chatJID, forms, isFromMe) {
				continue
			}
			if stored, err := messageStore.StoreMessage(msgID, chatJID, sender, content, ts, isFromMe,
				mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength); err == nil && stored {
				syncedCount++
				_, _ = messageStore.SetQuote(msgID, chatJID, sender, isFromMe, extractQuote(msg.Message.GetMessage()))
				_ = messageStore.SetThumbnail(msgID, chatJID, sender, isFromMe, stickerOf(msg.Message.GetMessage()).GetPngThumbnail())
				_ = messageStore.SetCard(msgID, chatJID, sender, isFromMe, cardOf(msg.Message.GetMessage()))
			}
		}
	}
	fmt.Printf("History sync complete. Stored %d messages.\n", syncedCount)
}

// toOpusVoice transcodes any audio ffmpeg can read into mono 48 kHz Ogg/Opus,
// WhatsApp's voice-note format. Input goes through a temp file, not a pipe:
// m4a keeps its index at the end of the file and can't be read from stdin.
func toOpusVoice(data []byte, ext string) ([]byte, error) {
	in, err := writeSecureTempFile(data, ext)
	if err != nil {
		return nil, err
	}
	defer os.Remove(in)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error", "-i", in,
		"-vn", "-ac", "1", "-ar", "48000", "-c:a", "libopus", "-b:a", "32k", "-application", "voip", "-f", "ogg", "pipe:1")
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("ffmpeg: %v: %s", err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// analyzeOggOpus tries to extract duration and generate a simple waveform from an Ogg Opus file
func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, fmt.Errorf("not a valid Ogg file (missing OggS signature)")
	}
	var lastGranule uint64
	var sampleRate uint32 = 48000
	var preSkip uint16
	var foundOpusHead bool

	for i := 0; i < len(data); {
		if i+27 >= len(data) {
			break
		}
		if string(data[i:i+4]) != "OggS" {
			i++
			continue
		}
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}
		if !foundOpusHead && pageSeqNum <= 1 {
			pageData := data[i : i+pageSize]
			headPos := bytes.Index(pageData, []byte("OpusHead"))
			if headPos >= 0 && headPos+12 < len(pageData) {
				headPos += 8
				if headPos+12 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
				}
			}
		}
		if granulePos != 0 {
			lastGranule = granulePos
		}
		i += pageSize
	}
	if lastGranule > 0 {
		durationSeconds := float64(lastGranule-uint64(preSkip)) / float64(sampleRate)
		duration = uint32(math.Ceil(durationSeconds))
	} else {
		duration = uint32(float64(len(data)) / 2000.0)
	}
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}
	waveform = placeholderWaveform(duration)
	return duration, waveform, nil
}

func minInt(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// placeholderWaveform generates a synthetic waveform for WhatsApp voice messages
func placeholderWaveform(duration uint32) []byte {
	const waveformLength = 64
	waveform := make([]byte, waveformLength)
	rand.Seed(int64(duration))
	baseAmplitude := 35.0
	frequencyFactor := float64(minInt(int(duration), 120)) / 30.0
	for i := range waveform {
		pos := float64(i) / float64(waveformLength)
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)
		val += (rand.Float64() - 0.5) * 15
		fadeInOut := math.Sin(pos * math.Pi)
		val = val * (0.7 + 0.3*fadeInOut)
		val = val + 50
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}
		waveform[i] = byte(val)
	}
	return waveform
}

// historyAuthor names who wrote an imported message. Empty when a group or a
// status does not say: a wrong author would let a stranger claim the row.
func historyAuthor(chat types.JID, msg *waWeb.WebMessageInfo) string {
	for _, p := range []string{msg.GetKey().GetParticipant(), msg.GetParticipant()} {
		if p != "" {
			return p
		}
	}
	if chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer {
		return chat.User
	}
	return ""
}
