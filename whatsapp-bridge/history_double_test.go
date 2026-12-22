package main

import "testing"

func TestHistoryImportSkipsMessageStoredUnderOtherAddress(t *testing.T) {
	store := archiveFixture(t)
	forms := []string{"2@lid", "2@s.whatsapp.net"}
	if _, err := store.db.Exec(`INSERT INTO messages (id,chat_jid,timestamp,is_from_me) VALUES
		('LIVE','2@s.whatsapp.net',now(),true), ('LIVE','9@s.whatsapp.net',now(),true), ('ELSEWHERE','9@s.whatsapp.net',now(),true)`); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		id, chat string
		mine     bool
		want     bool
	}{
		{"LIVE", "2@lid", true, true},             // the reported double
		{"LIVE", "2@s.whatsapp.net", true, false}, // the same row may refresh itself
		{"LIVE", "2@lid", false, false},           // a sender may reuse our id
		{"ELSEWHERE", "2@lid", true, false},       // another contact is another message
		{"NEW", "2@lid", true, false},
	} {
		if got := store.StoredUnderOther(c.id, c.chat, forms, c.mine); got != c.want {
			t.Errorf("%+v: got %v", c, got)
		}
	}
}
