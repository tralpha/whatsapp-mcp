package main

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	// WhatsApp repeats "composing" while somebody types and does not always say
	// when they stop.
	typingTTL      = 15 * time.Second
	liveWait       = 20 * time.Second // One held /api/live request.
	subscribeAgain = time.Minute      // Not asked about for this long: start over.
	subscribeRenew = 5 * time.Minute  // Still open: renew without forgetting.
)

type typist struct {
	Chats  []string `json:"chats"` // The chat under its phone and LID address.
	Name   string   `json:"name"`
	Audio  bool     `json:"audio"`
	sender string
	until  time.Time
}

type subscription struct{ asked, sent time.Time }

type liveSnapshot struct {
	Online   bool       `json:"online"`
	LastSeen *time.Time `json:"last_seen"`
	Typing   []typist   `json:"typing"`
	Tag      string     `json:"tag"`
}

// liveState is what WhatsApp told us on the current connection: who is online
// and who is typing. It is kept in memory only and never outlives the
// connection, so "online" cannot be an old answer.
type liveState struct {
	mu         sync.Mutex
	changed    chan struct{}
	presence   map[string]liveSnapshot
	typing     []typist
	subscribed map[string]subscription
}

var live = newLiveState()

func newLiveState() *liveState {
	return &liveState{changed: make(chan struct{}), presence: map[string]liveSnapshot{}, subscribed: map[string]subscription{}}
}

func (l *liveState) update(change func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	change()
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *liveState) reset() {
	l.update(func() {
		clear(l.presence)
		clear(l.subscribed)
		l.typing = nil
	})
}

func (l *liveState) seen(jid string, online bool, lastSeen time.Time) {
	now := liveSnapshot{Online: online}
	if !online && !lastSeen.IsZero() {
		now.LastSeen = &lastSeen
	}
	l.update(func() { l.presence[jid] = now })
}

func (l *liveState) typed(chat string, forms []string, sender, name, state string, audio bool, now time.Time) {
	l.update(func() {
		l.typing = slices.DeleteFunc(l.typing, func(t typist) bool {
			return !t.until.After(now) || (t.sender == sender && slices.Contains(t.Chats, chat))
		})
		if state == string(types.ChatPresenceComposing) {
			l.typing = append(l.typing, typist{Chats: forms, Name: name, Audio: audio, sender: sender, until: now.Add(typingTTL)})
		}
	})
}

// arrived ends typing for the people whose message just came in.
func (l *liveState) arrived(forms []string, group bool, senders ...string) {
	l.update(func() {
		l.typing = slices.DeleteFunc(l.typing, func(t typist) bool {
			return overlap(t.Chats, forms) && (!group || slices.Contains(senders, t.sender))
		})
	})
}

// subscribe reports whether WhatsApp must be asked for this contact's presence.
func (l *liveState) subscribe(jid string, forms []string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	s, known := l.subscribed[jid]
	fresh := !known || now.Sub(s.asked) > subscribeAgain
	if fresh {
		for _, f := range forms {
			delete(l.presence, f)
		}
	}
	send := fresh || now.Sub(s.sent) > subscribeRenew
	s.asked = now
	if send {
		s.sent = now
	}
	l.subscribed[jid] = s
	return send
}

// snapshot is the state of one chat, or everybody typing on the line when forms is nil.
func (l *liveState) snapshot(forms []string, now time.Time) liveSnapshot {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.snapshotLocked(forms, now)
}

func (l *liveState) snapshotLocked(forms []string, now time.Time) liveSnapshot {
	var out liveSnapshot
	for _, f := range forms {
		if p, ok := l.presence[f]; ok {
			out = p
		}
	}
	out.Typing = []typist{}
	for _, t := range l.typing {
		if t.until.After(now) && (forms == nil || overlap(t.Chats, forms)) {
			out.Typing = append(out.Typing, t)
		}
	}
	raw, _ := json.Marshal(out)
	hash := fnv.New64a()
	hash.Write(raw)
	out.Tag = strconv.FormatUint(hash.Sum64(), 36)
	return out
}

// wait returns once the state differs from the caller's tag, or after limit.
func (l *liveState) wait(ctx context.Context, forms []string, tag string, limit time.Duration) liveSnapshot {
	end := time.Now().Add(limit)
	for {
		now := time.Now()
		l.mu.Lock()
		changed, state := l.changed, l.snapshotLocked(forms, now)
		l.mu.Unlock()
		if state.Tag != tag || !now.Before(end) || ctx.Err() != nil {
			return state
		}
		next := end
		for _, t := range state.Typing {
			if t.until.Before(next) {
				next = t.until
			}
		}
		timer := time.NewTimer(time.Until(next) + time.Millisecond)
		select {
		case <-changed:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
}

func overlap(a, b []string) bool {
	return slices.ContainsFunc(a, func(s string) bool { return slices.Contains(b, s) })
}

func recordTyping(client *whatsmeow.Client, v *events.ChatPresence) {
	if v.IsFromMe {
		return
	}
	chat, name := v.Chat.ToNonAD(), ""
	if v.IsGroup {
		name = contactName(client, v.Sender, v.SenderAlt)
	}
	live.typed(chat.String(), chatForms(client, chat), v.Sender.User, name, string(v.State), v.Media == types.ChatPresenceMediaAudio, time.Now())
}

// contactName is how the owner knows a group member, empty when unknown.
func contactName(client *whatsmeow.Client, jids ...types.JID) string {
	push := ""
	for _, jid := range jids {
		if jid.IsEmpty() || client.Store == nil || client.Store.Contacts == nil {
			continue
		}
		for _, form := range chatForms(client, jid) {
			parsed, err := types.ParseJID(form)
			if err != nil {
				continue
			}
			contact, err := client.Store.Contacts.GetContact(context.Background(), parsed)
			if err == nil && contact.FullName != "" {
				return contact.FullName
			}
			if err == nil && push == "" {
				push = contact.PushName
			}
		}
	}
	return push
}

// handleLive is GET /api/live?jid=&tag=. With a jid it answers for that chat and
// asks WhatsApp for the contact's presence; without one it lists who is typing.
// The request is held until something differs from tag, up to liveWait. It
// never tells anybody anything about us.
func handleLive(client *whatsmeow.Client, logger waLog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !client.IsConnected() {
			http.Error(w, "Not connected to WhatsApp", http.StatusServiceUnavailable)
			return
		}
		var forms []string
		if raw := r.URL.Query().Get("jid"); raw != "" {
			jid, err := types.ParseJID(raw)
			if err != nil || !strings.Contains(raw, "@") {
				http.Error(w, "valid jid is required", http.StatusBadRequest)
				return
			}
			forms = chatForms(client, jid)
			if jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer {
				target := preferLID(client, jid.ToNonAD())
				if live.subscribe(target.String(), forms, time.Now()) {
					if err := client.SubscribePresence(r.Context(), target); err != nil {
						logger.Warnf("SubscribePresence: %v", err)
					}
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(live.wait(r.Context(), forms, r.URL.Query().Get("tag"), liveWait))
	}
}
