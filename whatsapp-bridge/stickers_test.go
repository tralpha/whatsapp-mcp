package main

import (
	"bytes"
	"image"
	"image/png"
	"path/filepath"
	"strings"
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
	if _, err := store.StoreMessage("S1", chat, "111", "", now, false, "sticker", "sticker_1.was", "https://x.net/a", []byte("k"), []byte("s"), []byte("e"), 9); err != nil {
		t.Fatal(err)
	}
	still := testPNG(t)
	if err := store.SetThumbnail("S1", chat, "111", false, still); err != nil {
		t.Fatal(err)
	}
	if got := store.Thumbnail("S1", chat); !bytes.Equal(got, still) {
		t.Fatalf("thumbnail %q", got)
	}
	if got := store.Thumbnail("missing", chat); got != nil {
		t.Fatal("thumbnail for an unknown message")
	}
	if _, err := store.StoreMessage("R1", chat, "111", "haha", now, false, "", "", "", nil, nil, nil, 0); err != nil {
		t.Fatal(err)
	}
	if q, err := store.SetQuote("R1", chat, "111", false, quote{ID: "S1"}); err != nil || q.Text != "[sticker]" {
		t.Fatalf("quote %+v %v", q, err)
	}
	pending, err := store.PendingArchives(10)
	if err != nil || len(pending) != 1 || pending[0].id != "S1" {
		t.Fatalf("a sticker is not archived: %v %v", pending, err)
	}
}

func testPNG(t *testing.T) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewGray(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// The sender chooses the message ID. In a group, a reused one must not put
// somebody else's picture on a message that is already there.
func TestThumbnailBelongsToItsSticker(t *testing.T) {
	store := testStore(t)
	const chat = "120@g.us"
	still := testPNG(t)
	save := func(id, sender string, mine bool, kind, name, sha string) {
		t.Helper()
		if _, err := store.StoreMessage(id, chat, sender, "", time.Now(), mine, kind, name, "https://x.net/a", []byte("k"), []byte(sha), []byte("e"), 9); err != nil {
			t.Fatal(err)
		}
	}
	save("PHOTO", "ann", false, "image", "image_1.jpg", "a")
	save("WEBP", "ann", false, "sticker", "sticker_1.webp", "b")
	save("VECTOR", "ann", false, "sticker", "sticker_1.was", "c")
	save("MINE", "me", true, "sticker", "sticker_1.was", "d")
	refused := func(why, id, sender string, png []byte) {
		t.Helper()
		_ = store.SetThumbnail(id, chat, sender, false, png)
		if store.Thumbnail(id, chat) != nil {
			t.Errorf("%s got a thumbnail", why)
		}
	}
	refused("a photo", "PHOTO", "ann", still)
	refused("a webp sticker", "WEBP", "ann", still)
	refused("somebody else's sticker", "VECTOR", "bob", still)
	refused("our own sticker", "MINE", "me", still)
	refused("a file that is not a PNG", "VECTOR", "ann", []byte("<svg onload=alert(1)>"))
	refused("an oversized PNG", "VECTOR", "ann", append(bytes.Clone(still), make([]byte, maxStickerBytes)...))

	if err := store.SetThumbnail("VECTOR", chat, "ann", false, still); err != nil || store.Thumbnail("VECTOR", chat) == nil {
		t.Fatal("the real thumbnail was refused", err)
	}
	// Another member reusing the ID changes nothing, neither file nor sender.
	save("VECTOR", "bob", false, "sticker", "sticker_2.was", "z")
	if sender, _, _ := store.GetMessageSource("VECTOR", chat); sender != "ann" || store.Thumbnail("VECTOR", chat) == nil {
		t.Fatal("another member replaced a stored message")
	}
	save("MINE", "bob", false, "sticker", "sticker_2.was", "z")
	if _, mine, _ := store.GetMessageSource("MINE", chat); !mine {
		t.Fatal("another member replaced our own message")
	}
	// The same delivery twice keeps the still, another file drops it.
	save("VECTOR", "ann", false, "sticker", "sticker_3.was", "c")
	if store.Thumbnail("VECTOR", chat) == nil {
		t.Fatal("a second delivery lost the thumbnail")
	}
	save("VECTOR", "ann", false, "sticker", "sticker_4.was", "y")
	if store.Thumbnail("VECTOR", chat) != nil {
		t.Fatal("the old thumbnail stands in for a new file")
	}
}

// Files were cached by chat and name: every sticker we send has the same name,
// and a document's name is chosen by its sender.
func TestMediaCachePathFollowsTheFile(t *testing.T) {
	a, b := mediaCachePath([]byte("a"), "sticker.webp"), mediaCachePath([]byte("b"), "sticker.webp")
	if a == b || a != mediaCachePath([]byte("a"), "sticker.webp") || !strings.HasSuffix(a, ".webp") {
		t.Fatal(a, b)
	}
	for _, name := range []string{"../../etc/passwd", "/etc/x.sh", "..", "a/../../b.pdf", ""} {
		if got := mediaCachePath([]byte("a"), name); filepath.Dir(got) != filepath.Dir(a) || filepath.Clean(got) != got {
			t.Errorf("%q escapes to %s", name, got)
		}
	}
}
