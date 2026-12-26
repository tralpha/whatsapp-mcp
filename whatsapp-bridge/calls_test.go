package main

import (
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestCallMedia(t *testing.T) {
	offer := func(tags ...string) *waBinary.Node {
		var children []waBinary.Node
		for _, tag := range tags {
			children = append(children, waBinary.Node{Tag: tag})
		}
		return &waBinary.Node{Tag: "offer", Content: children}
	}
	if got := callMedia(offer("audio", "net")); got != "audio" {
		t.Errorf("voice call: %q", got)
	}
	if got := callMedia(offer("audio", "video", "net")); got != "video" {
		t.Errorf("video call: %q", got)
	}
	if got := callMedia(offer("net")) + callMedia(nil); got != "" {
		t.Errorf("unknown call claimed %q", got)
	}
}

// Only a call that rang out becomes a line in the chat, exactly once.
func TestMissedCallRow(t *testing.T) {
	store := testStore(t)
	const chat = "111@lid"
	now := time.Now().Truncate(time.Second)
	offer := func(id, media string, at time.Time) {
		t.Helper()
		if err := store.RecordCallOffer(id, chat, chat, media, "", "", false, at); err != nil {
			t.Fatal(err)
		}
	}
	end := func(id, reason string, at time.Time) *MissedCall {
		t.Helper()
		mc, err := store.RecordCallTerminate(id, reason, at)
		if err != nil {
			t.Fatal(err)
		}
		return mc
	}
	offer("rang", "video", now.Add(-time.Minute))
	mc := end("rang", "", now)
	if mc == nil || mc.Media != "video" || !mc.EndedAt.Equal(now) {
		t.Fatalf("rang out: %+v", mc)
	}
	// Nobody has written here yet: the chat appears with the call.
	if err := store.StoreMissedCall("rang", chat, "Caller", mc); err != nil {
		t.Fatal(err)
	}
	var kind, content string
	var at, listed time.Time
	if err := store.db.QueryRow(`SELECT m.media_type,m.content,m.timestamp,c.last_message_time FROM messages m JOIN chats c ON c.jid=m.chat_jid
		WHERE m.id='call:rang' AND NOT m.is_from_me`).Scan(&kind, &content, &at, &listed); err != nil {
		t.Fatal(err)
	}
	if kind != "missed_video_call" || content != "" || !at.Equal(now) || !listed.Equal(now) {
		t.Fatalf("row %s %q %v %v", kind, content, at, listed)
	}
	if end("rang", "", now) != nil {
		t.Error("a repeated hang-up counts twice")
	}
	offer("answered", "audio", now)
	if err := store.RecordCallAccept("answered", now); err != nil {
		t.Fatal(err)
	}
	offer("declined", "audio", now)
	offer("elsewhere", "audio", now)
	if end("answered", "", now) != nil || end("declined", "rejected_elsewhere", now) != nil || end("elsewhere", "accepted_elsewhere", now) != nil {
		t.Error("an answered or declined call was reported as missed")
	}
	// WhatsApp is never asked for history before a call, nor told a call was read.
	if id, _, _, err := store.GetLatestMessageAnchor(chat); err != nil || id != "" {
		t.Errorf("history anchor %q %v", id, err)
	}
	if unread, err := store.UnreadInbound(chat); err != nil || len(unread) != 0 {
		t.Errorf("read receipts for %v %v", unread, err)
	}
}

// Calls from before this feature appear only where nothing can change: the
// chat was read since, and something newer was written.
func TestBackfillMissedCalls(t *testing.T) {
	store := testStore(t)
	now := time.Now().Truncate(time.Second)
	for _, chat := range []string{"read@lid", "unread@lid", "latest@lid", "own@lid"} {
		if err := store.StoreChat(chat, "", now); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordCallOffer("C-"+chat, chat, chat, "", "", "", false, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RecordCallTerminate("C-"+chat, "", now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
		if chat != "unread@lid" {
			if err := store.UpdateLastRead(chat, now); err != nil {
				t.Fatal(err)
			}
		}
		if chat != "latest@lid" {
			if _, err := store.StoreMessage("M", chat, "x", "later", now, true, "", "", "", nil, nil, nil, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	for range 2 {
		if _, err := store.BackfillMissedCalls([]string{"own"}); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	var chat, kind string
	if err := store.db.QueryRow(`SELECT count(*),max(chat_jid),max(media_type) FROM messages WHERE id LIKE 'call:%'`).Scan(&n, &chat, &kind); err != nil {
		t.Fatal(err)
	}
	if n != 1 || chat != "read@lid" || kind != "missed_call" {
		t.Fatalf("%d rows, %s, %s", n, chat, kind)
	}
}
