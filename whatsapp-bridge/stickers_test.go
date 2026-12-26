package main

import (
	"bytes"
	"testing"
	"time"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

func sticker(mime string, png []byte) *waProto.StickerMessage {
	return &waProto.StickerMessage{URL: proto.String("https://mmg.whatsapp.net/x?oh=1"), Mimetype: proto.String(mime),
		MediaKey: []byte("key"), FileSHA256: []byte("sha"), FileEncSHA256: []byte("enc"), FileLength: proto.Uint64(9),
		PngThumbnail: png, ContextInfo: &waProto.ContextInfo{StanzaID: proto.String("Q1"), Participant: proto.String("1@lid")}}
}

// Stickers were dropped as "no text, no media" until 2026-12-26.
func TestExtractSticker(t *testing.T) {
	kind, name, url, key, sha, enc, size := extractMediaInfo(&waProto.Message{StickerMessage: sticker("image/webp", nil)})
	if kind != "sticker" || mimeForMediaType(kind, name) != "image/webp" || url == "" || string(key) != "key" ||
		string(sha) != "sha" || string(enc) != "enc" || size != 9 {
		t.Fatalf("webp sticker: %s %s %s", kind, name, url)
	}
	// History sync delivers a vector sticker still wrapped, live events unwrap it.
	wrapped := &waProto.Message{LottieStickerMessage: &waProto.FutureProofMessage{
		Message: &waProto.Message{StickerMessage: sticker("application/was", []byte("png"))}}}
	for _, msg := range []*waProto.Message{wrapped, wrapped.LottieStickerMessage.Message} {
		kind, name, _, _, _, _, _ = extractMediaInfo(msg)
		if kind != "sticker" || !vectorSticker(name) || string(stickerOf(msg).GetPngThumbnail()) != "png" || extractQuote(msg).ID != "Q1" {
			t.Fatalf("vector sticker: %s %s", kind, name)
		}
	}
	if _, err := whatsAppMediaType("sticker"); err != nil {
		t.Fatal("a stored sticker cannot be downloaded")
	}
}

func webp(chunk string, body ...byte) []byte {
	return append(append([]byte("RIFF\x00\x00\x00\x00WEBP"+chunk), 0, 0, 0, 0), body...)
}

func TestWebpInfo(t *testing.T) {
	for name, c := range map[string]struct {
		data     []byte
		w, h     uint32
		animated bool
		ok       bool
	}{
		"animated": {webp("VP8X", 0x12, 0, 0, 0, 0xff, 1, 0, 0xff, 1, 0), 512, 512, true, true},
		"extended": {webp("VP8X", 0x10, 0, 0, 0, 0xff, 1, 0, 0x7f, 0, 0), 512, 128, false, true},
		"lossy":    {webp("VP8 ", 0, 0, 0, 0x9d, 1, 0x2a, 0, 2, 0, 1), 512, 256, false, true},
		"lossless": {webp("VP8L", 0x2f, 0xff, 0xc1, 0x7f, 0, 0, 0, 0, 0, 0), 512, 512, false, true},
		"jpeg":     {[]byte("\xff\xd8\xff\xe0 not a sticker at all, long enough"), 0, 0, false, false},
		"short":    {[]byte("RIFF\x00\x00\x00\x00WEBPVP8X"), 0, 0, false, false},
	} {
		w, h, animated, ok := webpInfo(c.data)
		if w != c.w || h != c.h || animated != c.animated || ok != c.ok {
			t.Errorf("%s: %dx%d animated=%v ok=%v", name, w, h, animated, ok)
		}
	}
}

// The stored thumbnail stands in for a vector sticker, and a quoted sticker
// gets a readable label.
func TestStickerStorage(t *testing.T) {
	store := testStore(t)
	const chat = "111@lid"
	now := time.Now()
	if err := store.StoreMessage("S1", chat, "111", "", now, false, "sticker", "sticker_1.was", "https://x.net/a", []byte("k"), []byte("s"), []byte("e"), 9); err != nil {
		t.Fatal(err)
	}
	if err := store.SetThumbnail("S1", chat, []byte("png")); err != nil {
		t.Fatal(err)
	}
	if got := store.Thumbnail("S1", chat); !bytes.Equal(got, []byte("png")) {
		t.Fatalf("thumbnail %q", got)
	}
	if got := store.Thumbnail("missing", chat); got != nil {
		t.Fatal("thumbnail for an unknown message")
	}
	if err := store.StoreMessage("R1", chat, "111", "haha", now, false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	if q, err := store.SetQuote("R1", chat, quote{ID: "S1"}); err != nil || q.Text != "[sticker]" {
		t.Fatalf("quote %+v %v", q, err)
	}
	pending, err := store.PendingArchives(10)
	if err != nil || len(pending) != 1 || pending[0].id != "S1" {
		t.Fatalf("a sticker is not archived: %v %v", pending, err)
	}
}
