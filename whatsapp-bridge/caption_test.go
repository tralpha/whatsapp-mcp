package main

import (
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
