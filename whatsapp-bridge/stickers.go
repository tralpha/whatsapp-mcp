package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"image/png"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

const (
	maxStickerBytes   = 1 << 20 // WhatsApp's own limit is 500 KB for an animated one.
	maxThumbnailBytes = 256 << 10
	isVectorSticker   = `media_type = 'sticker' AND filename LIKE '%.was'`
)

// stickerOf returns the sticker in a message. Live events arrive unwrapped,
// history sync still has WhatsApp's wrapper around vector stickers.
func stickerOf(msg *waProto.Message) *waProto.StickerMessage {
	if s := msg.GetStickerMessage(); s != nil {
		return s
	}
	return msg.GetLottieStickerMessage().GetMessage().GetStickerMessage()
}

// stickerFilename keeps the format: a vector sticker is a zipped Lottie file
// (application/was) that nothing here can draw.
func stickerFilename(s *waProto.StickerMessage) string {
	ext := ".webp"
	if s.GetIsLottie() || s.GetMimetype() == "application/was" {
		ext = ".was"
	}
	return "sticker_" + time.Now().Format("20060102_150405") + ext
}

func vectorSticker(filename string) bool { return strings.HasSuffix(filename, ".was") }

// SetThumbnail keeps the still picture WhatsApp sends along with a vector
// sticker. The sender chooses the message ID, so it only ever lands on that
// sender's own vector sticker.
func (store *MessageStore) SetThumbnail(id, chatJID, sender string, mine bool, still []byte) error {
	if len(still) == 0 || len(still) > maxThumbnailBytes {
		return nil
	}
	if _, err := png.DecodeConfig(bytes.NewReader(still)); err != nil {
		return nil
	}
	_, err := store.db.Exec(`UPDATE messages SET thumbnail = $5 WHERE id = $1 AND chat_jid = $2
		AND is_from_me = $4 AND (is_from_me OR `+samePerson("sender", "$3", "chat_jid")+`) AND `+isVectorSticker, id, chatJID, sender, mine, still)
	return err
}

// Thumbnail is the still picture of a vector sticker, nil for anything else.
func (store *MessageStore) Thumbnail(id, chatJID string) []byte {
	var still []byte
	_ = store.db.QueryRow(`SELECT thumbnail FROM messages WHERE id = $1 AND chat_jid = $2 AND `+isVectorSticker, id, chatJID).Scan(&still)
	return still
}

// webpInfo reads the size of a WebP picture and whether it moves.
func webpInfo(b []byte) (width, height uint32, animated, ok bool) {
	if len(b) < 30 || string(b[:4]) != "RIFF" || string(b[8:12]) != "WEBP" {
		return 0, 0, false, false
	}
	switch string(b[12:16]) {
	case "VP8X":
		size := func(at int) uint32 { return uint32(b[at]) | uint32(b[at+1])<<8 | uint32(b[at+2])<<16 }
		return size(24) + 1, size(27) + 1, b[20]&2 != 0, true
	case "VP8 ":
		return uint32(binary.LittleEndian.Uint16(b[26:]) & 0x3fff), uint32(binary.LittleEndian.Uint16(b[28:]) & 0x3fff), false, true
	case "VP8L":
		bits := binary.LittleEndian.Uint32(b[21:])
		return bits&0x3fff + 1, bits>>14&0x3fff + 1, false, true
	}
	return 0, 0, false, false
}

// handleSendSticker is POST /api/send-sticker {recipient, media_base64}: a WebP
// file sent as a real sticker. It has its own path so that a bridge without it
// answers 404 instead of sending the file as a photo.
func handleSendSticker(client *whatsmeow.Client, store *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Recipient   string `json:"recipient"`
			MediaBase64 string `json:"media_base64"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 2*maxStickerBytes)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.MediaBase64)
		width, height, animated, ok := webpInfo(data)
		if err != nil || !ok || len(data) > maxStickerBytes || req.Recipient == "" {
			http.Error(w, "recipient and a WebP sticker under 1 MB are required", http.StatusBadRequest)
			return
		}
		id, err := sendSticker(client, store, req.Recipient, data, width, height, animated)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Message: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Sticker sent", MessageID: id})
	}
}

func sendSticker(client *whatsmeow.Client, store *MessageStore, recipient string, data []byte, width, height uint32, animated bool) (string, error) {
	if !client.IsConnected() {
		return "", fmt.Errorf("Not connected to WhatsApp")
	}
	to, registered, err := resolveCanonicalChatJID(client, recipient)
	if err != nil {
		return "", fmt.Errorf("Error parsing JID: %w", err)
	}
	if !registered {
		return "", fmt.Errorf("recipient not registered on whatsapp: %s", recipient)
	}
	up, err := client.Upload(context.Background(), data, whatsmeow.MediaImage)
	if err != nil {
		return "", fmt.Errorf("Error uploading media: %w", err)
	}
	resp, err := client.SendMessage(context.Background(), to, stickerMessage(up, width, height, animated))
	if err != nil {
		return "", fmt.Errorf("Error sending message: %w", err)
	}
	persistOutbound(client, store, resp.ID, to, "", "sticker", "sticker.webp", up)
	return resp.ID, nil
}

func stickerMessage(up whatsmeow.UploadResponse, width, height uint32, animated bool) *waProto.Message {
	return &waProto.Message{StickerMessage: &waProto.StickerMessage{
		Mimetype: proto.String("image/webp"), Width: &width, Height: &height, IsAnimated: &animated,
		URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey,
		FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
	}}
}

// whatsAppMediaType maps a stored media_type to the keys its file was encrypted with.
func whatsAppMediaType(kind string) (whatsmeow.MediaType, error) {
	switch kind {
	case "image", "sticker":
		return whatsmeow.MediaImage, nil
	case "video":
		return whatsmeow.MediaVideo, nil
	case "audio":
		return whatsmeow.MediaAudio, nil
	case "document":
		return whatsmeow.MediaDocument, nil
	}
	return "", fmt.Errorf("unsupported media type: %s", kind)
}

// mediaCachePath names a downloaded file by its contents. Names repeat within a
// chat, and a document's name is chosen by its sender.
func mediaCachePath(sha []byte, filename string) string {
	ext := filepath.Ext(filename)
	if len(ext) < 2 || len(ext) > 12 {
		ext = ""
	}
	return filepath.Join("/tmp/whatsapp-media", hex.EncodeToString(sha)+ext)
}
