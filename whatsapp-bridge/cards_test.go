package main

import (
	"bytes"
	"encoding/json"
	"image"
	"image/jpeg"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Locations and contact cards used to be dropped: they hold no text and no file.
func TestLocationsAndContactsAreStored(t *testing.T) {
	store, client := testStore(t), fixtureClient(nil)
	them := types.NewJID("777", types.HiddenUserServer)
	if err := store.StoreChat("777@lid", "Fixture", time.Now()); err != nil {
		t.Fatal(err)
	}
	receive := func(id string, m *waE2E.Message) {
		handleMessage(client, store, &events.Message{Message: m, Info: types.MessageInfo{ID: id, Timestamp: time.Now(),
			MessageSource: types.MessageSource{Chat: them, Sender: them}}}, waLog.Noop, "vita", "", "")
	}
	row := func(id string) (kind, content, quoted string, c card) {
		t.Helper()
		var raw []byte
		if err := store.db.QueryRow(`SELECT media_type, content, coalesce(quoted_text,''), coalesce(card,'{}') FROM messages WHERE id=$1`, id).Scan(&kind, &content, &quoted, &raw); err != nil {
			t.Fatal(id, err)
		}
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatal(err)
		}
		return
	}
	at := func(lat, lng float64) *waE2E.LocationMessage {
		return &waE2E.LocationMessage{DegreesLatitude: &lat, DegreesLongitude: &lng}
	}
	place := at(3.91, 11.5)
	place.Name, place.Address = proto.String("Hotel\x00"), proto.String("Rue 1, Yaounde")
	var still bytes.Buffer
	if err := jpeg.Encode(&still, image.NewGray(image.Rect(0, 0, 8, 8)), nil); err != nil {
		t.Fatal(err)
	}
	place.JPEGThumbnail = still.Bytes()
	receive("L1", &waE2E.Message{LocationMessage: place})
	if kind, content, _, c := row("L1"); kind != "location" || content != "Hotel, Rue 1, Yaounde" ||
		c.Location == nil || c.Location.Lat != 3.91 || c.Location.Lng != 11.5 || c.Location.Name != "Hotel" || !bytes.Equal(c.Location.Thumb, still.Bytes()) {
		t.Errorf("location: %s %q %+v", kind, content, c.Location)
	}
	live := func(lat float64, seq int64) *waE2E.Message {
		return &waE2E.Message{LiveLocationMessage: &waE2E.LiveLocationMessage{DegreesLatitude: &lat, DegreesLongitude: proto.Float64(11.5),
			Caption: proto.String("On my way"), SequenceNumber: &seq, AccuracyInMeters: proto.Uint32(12)}}
	}
	receive("L2", live(3.91, 1))
	receive("L2", live(3.92, 2)) // Should WhatsApp ever repeat it, the latest place wins.
	if kind, content, _, c := row("L2"); kind != "live_location" || content != "On my way" || c.Location == nil || c.Location.Lat != 3.92 || c.Location.Accuracy != 12 {
		t.Errorf("live location: %s %q %+v", kind, content, c.Location)
	}
	notPicture := at(1, 1)
	notPicture.JPEGThumbnail = []byte("<svg>")
	if cardOf(&waE2E.Message{LocationMessage: notPicture}).Location.Thumb != nil {
		t.Error("kept a map picture that is not one")
	}
	receive("L3", &waE2E.Message{LocationMessage: at(math.NaN(), 500)})
	if kind, _, _, c := row("L3"); kind != "location" || c.Location != nil {
		t.Errorf("impossible place: %s %+v", kind, c.Location)
	}
	ann := "BEGIN:VCARD\r\nVERSION:3.0\r\nN:Doe;Ann;;;\r\nFN:Ann Doe\\, chef\r\nORG:Fixture\\; Ltd;Kitchen\r\nitem1.TEL;waid=237600:+237 6 00\r\n" +
		"item1.X-ABLabel:Mobile\r\nTEL;TYPE=WORK,VOICE:+33 1 23\r\nEMAIL;type=INTERNET:ann@exam\r\n ple.com\r\nEND:VCARD"
	receive("C1", &waE2E.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Ann"), Vcard: &ann}})
	want := person{Name: "Ann", Org: "Fixture; Ltd", Emails: []string{"ann@example.com"},
		Phones: []phone{{Number: "+237 6 00", WA: "237600", Label: "Mobile"}, {Number: "+33 1 23", Label: "Work"}}}
	if kind, content, _, c := row("C1"); kind != "contact" || content != "Ann" || !reflect.DeepEqual(c.Contacts, []person{want}) {
		t.Errorf("contact: %s %q %+v", kind, content, c.Contacts)
	}
	qp := "BEGIN:VCARD\nVERSION:2.1\nFN;CHARSET=UTF-8;ENCODING=QUOTED-PRINTABLE:Ren=C3=A9e\nTEL;CELL:699\nEND:VCARD"
	receive("C2", &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{DisplayName: proto.String("3 contacts"),
		Contacts: []*waE2E.ContactMessage{{Vcard: &ann}, {Vcard: &qp}, {}}}})
	if kind, content, _, c := row("C2"); kind != "contact" || content != "Ann Doe, chef, Renée" || len(c.Contacts) != 2 || c.Contacts[1].Phones[0].Number != "699" {
		t.Errorf("contacts: %s %q %+v", kind, content, c.Contacts)
	}
	hidden := &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{LocationMessage: place}}}
	if cardKind(hidden) != "location" || extractTextContent(hidden) != "Hotel, Rue 1, Yaounde" || cardOf(hidden).Location == nil {
		t.Error("a location in a disappearing chat is lost from history")
	}
	// A reply to a place without a name still says what it answers.
	receive("L4", &waE2E.Message{LocationMessage: at(1, 1)})
	receive("R1", &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("ok"), ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("L4")}}})
	if _, _, quoted, _ := row("R1"); quoted != "[location]" {
		t.Errorf("quote: %q", quoted)
	}
	quoting := at(1, 1)
	quoting.ContextInfo = &waE2E.ContextInfo{StanzaID: proto.String("L1")}
	receive("L5", &waE2E.Message{LocationMessage: quoting})
	if _, _, quoted, _ := row("L5"); quoted != "Hotel, Rue 1, Yaounde" {
		t.Errorf("a location can answer a message: %q", quoted)
	}
	receive("L4", &waE2E.Message{Conversation: proto.String("Never mind")})
	if _, content, _, c := row("L4"); content != "Never mind" || c.Location != nil {
		t.Errorf("a text kept the place that was there before: %q %+v", content, c.Location)
	}
	// Another sender's message under the same ID changes nothing.
	if err := store.SetCard("L1", "120@g.us", "888", false, card{Location: &placeCard{Lat: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, c := row("L1"); c.Location.Lat != 3.91 {
		t.Error("a stranger moved a location")
	}
}

func TestCardsFromStrangersStayWithinBounds(t *testing.T) {
	long := &waE2E.LocationMessage{DegreesLatitude: proto.Float64(1), DegreesLongitude: proto.Float64(1),
		Address: proto.String("Rue 1\nYaounde " + strings.Repeat("é", 500))}
	if a := cardOf(&waE2E.Message{LocationMessage: long}).Location.Address; !strings.HasPrefix(a, "Rue 1 Yaounde") || utf8.RuneCountInString(a) != 200 {
		t.Errorf("address of %d characters: %.30q", utf8.RuneCountInString(a), a)
	}
	many := make([]*waE2E.ContactMessage, 5000)
	for i := range many {
		many[i] = &waE2E.ContactMessage{Vcard: proto.String("TEL:1")}
	}
	many[0] = &waE2E.ContactMessage{Vcard: proto.String("TEL:1\nPHOTO:" + strings.Repeat("A", 1<<20) + "\nORG:Late")}
	if c := cardOf(&waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{Contacts: many}}).Contacts; len(c) != 100 || c[0].Org != "" {
		t.Errorf("%d contacts, first %+v", len(c), c[0])
	}
	deep := &waE2E.Message{LocationMessage: long}
	for range 1000 {
		deep = &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: deep}}
	}
	if cardKind(deep) != "" {
		t.Error("followed a thousand wrappers")
	}
	if v := (person{Name: "A", Phones: []phone{{Number: "1", WA: "1\nNOTE:x"}}}).vcard(); strings.Contains(v, "NOTE") {
		t.Errorf("a number added a line: %q", v)
	}
}

func TestSentCardsReadBackTheSame(t *testing.T) {
	people := []person{{Name: "Ann; the, first\nEND:VCARD", Org: "X", Phones: []phone{{Number: "+237 600", WA: "237600"}}}, {Name: "Bo", Phones: []phone{{Number: "+331"}}}}
	for _, c := range []card{{Contacts: people[:1]}, {Contacts: people}, {Location: &placeCard{Lat: -3.5, Lng: 11, Name: "Gate", Address: "Road"}}} {
		m, err := c.message()
		if err != nil {
			t.Fatal(err)
		}
		got := cardOf(m)
		if len(c.Contacts) > 0 {
			got.Contacts[0].Name = strings.ReplaceAll(got.Contacts[0].Name, " END", "\nEND")
		}
		if !reflect.DeepEqual(got, c) {
			t.Errorf("%+v became %+v", c, got)
		}
	}
	for _, c := range []card{{}, {Contacts: []person{{Name: "No number"}}}, {Contacts: []person{{Phones: []phone{{Number: "+1"}}}}},
		{Location: &placeCard{Lat: 91}}, {Location: &placeCard{}, Contacts: people}, {Contacts: make([]person, 101)}} {
		if _, err := c.message(); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}
