package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// Exercise the actual receipt write and the same SQL read used by GET /api/media.
// The table is private to this connection and vanishes on close.
func TestOutboundReceiptRetainsUploadedMedia(t *testing.T) {
	dsn := os.Getenv("BRIDGE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set BRIDGE_TEST_PG_DSN to a disposable local PostgreSQL database")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Scheme != "postgresql" || target.Hostname() != "127.0.0.1" ||
		!strings.HasPrefix(target.Path, "/inbox_dev") {
		t.Fatal("this fixture requires a disposable local inbox_dev database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TEMP TABLE messages (
		id text, chat_jid text, sender text, content text, timestamp timestamptz, is_from_me boolean,
		media_type text, filename text, url text, media_key bytea, file_sha256 bytea,
		file_enc_sha256 bytea, file_length bigint, PRIMARY KEY (id,chat_jid))`); err != nil {
		t.Fatal(err)
	}
	store := &MessageStore{db: db}
	client := &whatsmeow.Client{}
	chat := types.NewJID("fixture", types.DefaultUserServer)
	for _, filename := range []string{"fixture.jpg", "fixture.mp4", "voice.ogg", "fixture.pdf"} {
		t.Run(filename, func(t *testing.T) {
			kind, _ := resolveMediaKind(filename)
			mediaType := mediaTypeLabel(kind)
			data := []byte("synthetic uploaded payload for " + filename)
			if kind == whatsmeow.MediaAudio {
				if _, err := exec.LookPath("ffmpeg"); err != nil {
					t.Skip("ffmpeg is required for the converted voice fixture")
				}
				wav, err := exec.Command("ffmpeg", "-v", "error", "-f", "lavfi", "-i", "sine=duration=1", "-f", "wav", "pipe:1").Output()
				if err != nil {
					t.Fatal(err)
				}
				data, err = toOpusVoice(wav, ".wav")
				if err != nil || !bytes.HasPrefix(data, []byte("OggS")) {
					t.Fatalf("converting fixture WAV to uploadable Opus: %v", err)
				}
			}
			hash := sha256.Sum256(data)
			encHash := sha256.Sum256([]byte("encrypted " + filename))
			key := sha256.Sum256([]byte("test key for " + filename))
			upload := whatsmeow.UploadResponse{URL: "https://mmg.whatsapp.net/synthetic?fixture=1",
				DirectPath: "/synthetic?fixture=1", MediaKey: key[:], FileSHA256: hash[:],
				FileEncSHA256: encHash[:], FileLength: uint64(len(data))}
			if kind == whatsmeow.MediaAudio {
				upload.URL = "" // A direct path suffices for whatsmeow's media downloader.
			}
			persistOutbound(client, store, filename, chat, "synthetic caption", mediaType, filename, upload)
			mt, name, location, gotKey, sha, encSHA, length, err := store.GetMediaInfo(filename, chat.String())
			if err != nil || mt != mediaType || name != filename || extractDirectPathFromURL(location) != upload.DirectPath ||
				!bytes.Equal(gotKey, key[:]) || !bytes.Equal(sha, hash[:]) || !bytes.Equal(encSHA, encHash[:]) ||
				length != uint64(len(data)) {
				t.Fatalf("stored receipt cannot reconstruct the uploaded %s attachment: %v", mediaType, err)
			}
			if upload.URL != "" && location != upload.URL {
				t.Error("stored receipt lost the upload URL")
			}
		})
	}
	// Plain sends and quoted text replies use an empty upload.
	persistOutbound(client, store, "text", chat, "synthetic reply", "", "", whatsmeow.UploadResponse{})
	mt, filename, location, key, sha, encSHA, length, err := store.GetMediaInfo("text", chat.String())
	if err != nil || mt != "" || filename != "" || location != "" || len(key)+len(sha)+len(encSHA) != 0 || length != 0 {
		t.Fatalf("text receipt unexpectedly contains attachment metadata: %v", err)
	}
}
