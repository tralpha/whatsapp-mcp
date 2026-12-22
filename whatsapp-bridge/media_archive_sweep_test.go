package main

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func archiveFixture(t *testing.T) *MessageStore {
	t.Helper()
	dsn := os.Getenv("BRIDGE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set BRIDGE_TEST_PG_DSN to a disposable local PostgreSQL database")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/inbox_dev") {
		t.Fatal("this fixture requires a disposable local inbox_dev database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TEMP TABLE messages (id text, chat_jid text, timestamp timestamptz, is_from_me boolean,
		media_type text, filename text, url text, media_key bytea, file_length bigint, deleted_at timestamptz,
		archive_key text, archive_etag text, archived_at timestamptz, archive_error text,
		archive_attempts int NOT NULL DEFAULT 0, archive_tried_at timestamptz, PRIMARY KEY (id, chat_jid));
		CREATE TEMP TABLE whatsmeow_chat_settings (chat_jid text, archived boolean);
		INSERT INTO messages (id,chat_jid,timestamp,is_from_me,media_type,url,media_key,file_length,deleted_at) VALUES
		('direct','1@s.whatsapp.net',now(),false,'image','u','k',10,null),
		('deleted','2@lid',now()-interval '1 min',false,'video','u','k',10,now()),
		('sent','2@lid',now()-interval '2 min',true,'document','u','k',10,null),
		('family','fam@g.us',now()-interval '3 min',false,'image','u','k',10,null),
		('adverts','ads@g.us',now(),false,'video','u','k',10,null),
		('quit','old@g.us',now(),false,'video','u','k',10,null),
		('shelved','arch@g.us',now(),false,'video','u','k',10,null),
		('status','status@broadcast',now(),false,'video','u','k',10,null),
		('channel','c@newsletter',now(),false,'video','u','k',10,null),
		('huge','1@s.whatsapp.net',now(),false,'document','u','k',2000000000,null),
		('expired','1@s.whatsapp.net',now()-interval '31 days',false,'image','u','k',10,null);
		INSERT INTO messages (id,chat_jid,timestamp,is_from_me) VALUES
		('t1','fam@g.us',now()-interval '80 days',true),('t2','old@g.us',now()-interval '91 days',true),
		('t3','arch@g.us',now(),true),('t4','ads@g.us',now(),false);
		INSERT INTO whatsmeow_chat_settings VALUES ('arch@g.us',true),('fam@g.us',false)`); err != nil {
		t.Fatal(err)
	}
	return &MessageStore{db: db}
}

func TestSweepKeepsDirectChatsAndOurGroupsOnly(t *testing.T) {
	store := archiveFixture(t)
	var got []string
	saved, failed := sweepArchive(context.Background(), store, waLog.Noop, func(_ context.Context, p pendingArchive) error {
		got = append(got, p.id)
		return store.StoreArchiveSuccess(p.id, p.chatJID, "key", "etag")
	})
	if strings.Join(got, ",") != "direct,deleted,sent,family" || saved != 4 || failed != 0 {
		t.Fatalf("archived %v, saved=%d failed=%d", got, saved, failed)
	}
	if again, err := store.PendingArchives(archiveBatch); err != nil || len(again) != 0 {
		t.Fatalf("already kept files came back: %v %v", again, err)
	}
	for id, chat := range map[string]string{"adverts": "ads@g.us", "status": "status@broadcast", "shelved": "arch@g.us"} {
		if store.ShouldArchive(id, chat) {
			t.Fatalf("opening %s must not keep a copy", id)
		}
	}
	if !store.ShouldArchive("family", "fam@g.us") {
		t.Fatal("opening a family file must keep a copy")
	}
}

func TestSweepBacksOffAndStopsWhenWhatsAppDroppedTheFile(t *testing.T) {
	store := archiveFixture(t)
	fail := func(_ context.Context, p pendingArchive) error {
		if p.id == "direct" {
			return whatsmeow.ErrMediaDownloadFailedWith410
		}
		return errors.New("R2 unavailable")
	}
	if saved, failed := sweepArchive(context.Background(), store, waLog.Noop, fail); saved != 0 || failed != 4 {
		t.Fatalf("saved=%d failed=%d", saved, failed)
	}
	if now, _ := store.PendingArchives(archiveBatch); len(now) != 0 {
		t.Fatalf("retried without waiting: %v", now)
	}
	if _, err := store.db.Exec(`UPDATE messages SET archive_tried_at = now() - interval '16 minutes' WHERE archive_attempts > 0`); err != nil {
		t.Fatal(err)
	}
	later, err := store.PendingArchives(archiveBatch)
	if err != nil || len(later) != 3 {
		t.Fatalf("want the 3 temporary failures again, got %v %v", later, err)
	}
	for _, p := range later {
		if p.id == "direct" {
			t.Fatal("a file WhatsApp dropped must not be retried")
		}
	}
}
