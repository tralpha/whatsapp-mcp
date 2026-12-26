package main

import (
	"context"
	"testing"
	"time"
)

func TestLiveTyping(t *testing.T) {
	const chat, group = "111@lid", "222@g.us"
	forms := []string{"237600000001@s.whatsapp.net", chat}
	now := time.Now()
	l := newLiveState()
	l.typed(chat, forms, "111", "", "composing", false, now)
	l.typed(group, []string{group}, "333", "Amina", "composing", true, now)
	one := l.snapshot(forms, now)
	if len(one.Typing) != 1 || one.Typing[0].Audio || len(one.Typing[0].Chats) != 2 {
		t.Fatalf("open chat: %+v", one)
	}
	if all := l.snapshot(nil, now); len(all.Typing) != 2 || all.Online || all.LastSeen != nil {
		t.Fatalf("list: %+v", all)
	}
	if got := l.snapshot([]string{group}, now).Typing[0]; got.Name != "Amina" || !got.Audio {
		t.Fatalf("group: %+v", got)
	}
	// Nothing says "stopped": it ends by itself.
	if got := l.snapshot(forms, now.Add(typingTTL+time.Millisecond)); len(got.Typing) != 0 {
		t.Fatal("typing never expires")
	}
	l.typed(chat, forms, "111", "", "paused", false, now)
	if got := l.snapshot(forms, now); len(got.Typing) != 0 {
		t.Fatal("paused still shows typing")
	}
	// The message ends typing for its own sender only.
	l.typed(group, []string{group}, "444", "Paul", "composing", false, now)
	l.arrived([]string{group}, true, "333")
	if got := l.snapshot([]string{group}, now).Typing; len(got) != 1 || got[0].Name != "Paul" {
		t.Fatalf("after a message: %+v", got)
	}
}

func TestLivePresence(t *testing.T) {
	forms := []string{"237600000001@s.whatsapp.net", "111@lid"}
	now := time.Now()
	l := newLiveState()
	if first, again := l.subscribe("111@lid", forms, now), l.subscribe("111@lid", forms, now.Add(time.Second)); !first || again {
		t.Fatal("one subscription per open chat")
	}
	l.seen("111@lid", true, time.Time{})
	if got := l.snapshot(forms, now); !got.Online {
		t.Fatal("not online")
	}
	last := now.Add(-time.Hour).Truncate(time.Second)
	l.seen("111@lid", false, last)
	if got := l.snapshot(forms, now); got.Online || got.LastSeen == nil || !got.LastSeen.Equal(last) {
		t.Fatalf("last seen: %+v", got)
	}
	l.seen("111@lid", false, time.Time{}) // They hide it: say nothing.
	if got := l.snapshot(forms, now); got.Online || got.LastSeen != nil {
		t.Fatalf("hidden: %+v", got)
	}
	// Coming back later must not show an old "online" while WhatsApp answers.
	l.seen("111@lid", true, time.Time{})
	if !l.subscribe("111@lid", forms, now.Add(10*time.Minute)) || l.snapshot(forms, now).Online {
		t.Fatal("stale online after reopening")
	}
	l.seen("111@lid", true, time.Time{})
	l.reset()
	if l.snapshot(forms, now).Online || !l.subscribe("111@lid", forms, now.Add(10*time.Minute)) {
		t.Fatal("state survived a lost connection")
	}
}

// A held request answers as soon as something changes, and otherwise at the end.
func TestLiveWait(t *testing.T) {
	forms := []string{"111@lid"}
	l := newLiveState()
	idle := l.wait(context.Background(), forms, "", time.Minute)
	if idle.Tag == "" {
		t.Fatal("the first request must answer at once")
	}
	began := time.Now()
	if got := l.wait(context.Background(), forms, idle.Tag, 50*time.Millisecond); got.Tag != idle.Tag || time.Since(began) < 50*time.Millisecond {
		t.Fatal("answered without a change")
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		l.typed("999@lid", []string{"999@lid"}, "999", "", "composing", false, time.Now()) // another chat
		l.typed("111@lid", forms, "111", "", "composing", false, time.Now())
	}()
	began = time.Now()
	if got := l.wait(context.Background(), forms, idle.Tag, 5*time.Second); len(got.Typing) != 1 || time.Since(began) > time.Second {
		t.Fatalf("typing took %v: %+v", time.Since(began), got)
	}
}
