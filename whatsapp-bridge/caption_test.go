package main

import (
	"go.mau.fi/whatsmeow/types"
	"testing"

	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

func TestExtractTextContentCaptions(t *testing.T) {
	c := proto.String("pool day")
	for name, m := range map[string]*waProto.Message{
		"image":    {ImageMessage: &waProto.ImageMessage{Caption: c}},
		"video":    {VideoMessage: &waProto.VideoMessage{Caption: c}},
		"document": {DocumentMessage: &waProto.DocumentMessage{Caption: c}},
		"doc-wrap": {DocumentWithCaptionMessage: &waProto.FutureProofMessage{Message: &waProto.Message{DocumentMessage: &waProto.DocumentMessage{Caption: c}}}},
		"viewonce": {ViewOnceMessageV2: &waProto.FutureProofMessage{Message: &waProto.Message{ImageMessage: &waProto.ImageMessage{Caption: c}}}},
	} {
		if got := extractTextContent(m); got != "pool day" {
			t.Errorf("%s: got %q", name, got)
		}
	}
	if got := extractTextContent(&waProto.Message{ImageMessage: &waProto.ImageMessage{}}); got != "" {
		t.Errorf("no caption: got %q", got)
	}
}

func TestPosterJID(t *testing.T) {
	known := func(j types.JID) bool {
		return j.String() == "111222333444555@lid" || j.String() == "237600000001@s.whatsapp.net"
	}
	for in, want := range map[string]string{
		"111222333444555":       "111222333444555@lid",
		"237600000001":          "237600000001@s.whatsapp.net",
		"+237600000001":         "237600000001@s.whatsapp.net",
		"999@lid":               "999@lid",
		"111222333444555:3@lid": "111222333444555@lid",
	} {
		got, err := posterJID(in, known)
		if err != nil || got.String() != want {
			t.Errorf("%s: got %v %v, want %s", in, got, err, want)
		}
	}
	if _, err := posterJID("123456789", known); err == nil {
		t.Error("unknown bare digits must be refused")
	}
}

func TestStatusQuoteMessage(t *testing.T) {
	m := statusQuoteMessage("sunset", "image", "https://mmg/x", []byte{1}, []byte{2}, []byte{3}, 9)
	if im := m.GetImageMessage(); im.GetCaption() != "sunset" || im.GetURL() != "https://mmg/x" || im.GetFileLength() != 9 || len(im.GetMediaKey()) != 1 {
		t.Fatalf("image quote: %v", m)
	}
	if m := statusQuoteMessage("", "video", "u", nil, nil, nil, 1); m.GetVideoMessage() == nil || m.GetVideoMessage().Caption != nil {
		t.Fatalf("video quote: %v", m)
	}
	if statusQuoteMessage("hi", "", "", nil, nil, nil, 0).GetConversation() != "hi" || statusQuoteMessage("", "", "", nil, nil, nil, 0) != nil {
		t.Fatal("text quote")
	}
}
