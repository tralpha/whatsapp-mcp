package main

import (
	"time"

	"github.com/lib/pq"
	waBinary "go.mau.fi/whatsmeow/binary"
)

// A missed call is also a row in messages, so it takes its place in the chat,
// the chat list and the unread count like anything else that arrives. Its id is
// ours ("call:<call_id>"), so WhatsApp must never be asked about it.
const realMessage = `id NOT LIKE 'call:%'`

// callMedia tells a video call from a voice call. WhatsApp names no type on a
// one-to-one call: the offer lists what the caller's phone can stream.
func callMedia(offer *waBinary.Node) string {
	if offer == nil {
		return ""
	}
	if _, ok := offer.GetOptionalChildByTag("video"); ok {
		return "video"
	}
	if _, ok := offer.GetOptionalChildByTag("audio"); ok {
		return "audio"
	}
	return ""
}

func missedCallType(media string) string {
	switch media {
	case "video":
		return "missed_video_call"
	case "audio":
		return "missed_voice_call"
	}
	return "missed_call"
}

// StoreMissedCall files the call at the moment it ended: until then it was not
// missed, and a chat read while the phone rang must still show it as unread.
func (store *MessageStore) StoreMissedCall(callID, chatJID, name string, mc *MissedCall) error {
	if _, err := store.db.Exec(`INSERT INTO chats (jid, name, last_message_time) VALUES ($1, $2, $3)
		ON CONFLICT (jid) DO UPDATE SET last_message_time = GREATEST(chats.last_message_time, EXCLUDED.last_message_time)`,
		chatJID, name, mc.EndedAt); err != nil {
		return err
	}
	_, err := store.db.Exec(`INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me, media_type)
		VALUES ('call:' || $1, $2, split_part($2, '@', 1), '', $3, false, $4) ON CONFLICT DO NOTHING`,
		callID, chatJID, mc.EndedAt, missedCallType(mc.Media))
	return err
}

// BackfillMissedCalls adds calls recorded before this existed, only where they
// change nothing: the chat was read after the call and has something newer, so
// no unread count, order or preview moves. ownUsers are our own addresses.
func (store *MessageStore) BackfillMissedCalls(ownUsers []string) (int64, error) {
	res, err := store.db.Exec(`INSERT INTO messages (id, chat_jid, sender, content, timestamp, is_from_me, media_type)
		SELECT 'call:' || c.call_id, ch.jid, split_part(ch.jid, '@', 1), '', c.terminated_at, false,
			CASE c.media WHEN 'video' THEN 'missed_video_call' WHEN 'audio' THEN 'missed_voice_call' ELSE 'missed_call' END
		FROM calls c JOIN chats ch ON ch.jid = regexp_replace(c.from_jid, ':[0-9]+@', '@')
		WHERE c.terminated_at IS NOT NULL AND c.accepted_at IS NULL AND c.rejected_at IS NULL AND NOT c.is_group
			AND COALESCE(c.terminate_reason, '') NOT IN ('accepted_elsewhere', 'rejected_elsewhere')
			AND split_part(ch.jid, '@', 1) <> ALL($1) AND ch.jid NOT LIKE '%@g.us' AND ch.last_read_at > c.terminated_at
			AND EXISTS (SELECT 1 FROM messages m WHERE m.chat_jid = ch.jid AND m.timestamp > c.terminated_at AND m.id NOT LIKE 'call:%')
		ON CONFLICT DO NOTHING`, pq.Array(ownUsers))
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func endedAt(terminated, offered time.Time) time.Time {
	if !terminated.IsZero() {
		return terminated
	}
	if !offered.IsZero() {
		return offered
	}
	return time.Now()
}
