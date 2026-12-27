package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image/jpeg"
	"io"
	"math"
	"mime/quotedprintable"
	"net/http"
	"regexp"
	"strings"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"google.golang.org/protobuf/proto"
)

// card is what the inbox draws for a location or for shared contacts.
type card struct {
	Location *placeCard `json:"location,omitempty"`
	Contacts []person   `json:"contacts,omitempty"`
}

type placeCard struct {
	Lat      float64 `json:"lat"`
	Lng      float64 `json:"lng"`
	Name     string  `json:"name,omitempty"`
	Address  string  `json:"address,omitempty"`
	Accuracy uint32  `json:"accuracy,omitempty"`
	Thumb    []byte  `json:"thumb,omitempty"` // The small map the sender's phone drew.
}

func mapPicture(b []byte) []byte {
	if len(b) > maxThumbnailBytes {
		return nil
	}
	if _, err := jpeg.DecodeConfig(bytes.NewReader(b)); err != nil {
		return nil
	}
	return b
}

type person struct {
	Name   string   `json:"name"`
	Org    string   `json:"org,omitempty"`
	Phones []phone  `json:"phones,omitempty"`
	Emails []string `json:"emails,omitempty"`
}

type phone struct {
	Number string `json:"number"`
	WA     string `json:"wa,omitempty"` // Digits, when WhatsApp knows the number.
	Label  string `json:"label,omitempty"`
}

const maxSharedContacts = 100

func (p *placeCard) valid() bool {
	return math.Abs(p.Lat) <= 90 && math.Abs(p.Lng) <= 180 // False for NaN too.
}

func clean(s string) string { return strings.TrimSpace(pgText(s)) }

// unwrapped peels the wrappers of disappearing messages. Live events arrive
// without them, history sync does not.
func unwrapped(m *waProto.Message) *waProto.Message {
	for _, inner := range []*waProto.Message{m.GetEphemeralMessage().GetMessage(), m.GetDeviceSentMessage().GetMessage()} {
		if inner != nil {
			return unwrapped(inner)
		}
	}
	return m
}

// cardKind is the media_type of a location or contact message, "" for others.
func cardKind(m *waProto.Message) string {
	m = unwrapped(m)
	switch {
	case m.GetLiveLocationMessage() != nil, m.GetLocationMessage().GetIsLive():
		return "live_location"
	case m.GetLocationMessage() != nil:
		return "location"
	case m.GetContactMessage() != nil, m.GetContactsArrayMessage() != nil:
		return "contact"
	}
	return ""
}

func cardOf(m *waProto.Message) (c card) {
	m = unwrapped(m)
	if l := m.GetLocationMessage(); l != nil {
		c.Location = &placeCard{Lat: l.GetDegreesLatitude(), Lng: l.GetDegreesLongitude(), Name: clean(l.GetName()), Address: clean(l.GetAddress()), Accuracy: l.GetAccuracyInMeters(), Thumb: mapPicture(l.GetJPEGThumbnail())}
	} else if l := m.GetLiveLocationMessage(); l != nil {
		c.Location = &placeCard{Lat: l.GetDegreesLatitude(), Lng: l.GetDegreesLongitude(), Accuracy: l.GetAccuracyInMeters(), Thumb: mapPicture(l.GetJPEGThumbnail())}
	}
	if c.Location != nil && !c.Location.valid() {
		c.Location = nil
	}
	shared := m.GetContactsArrayMessage().GetContacts()
	if one := m.GetContactMessage(); one != nil {
		shared = append(shared, one)
	}
	for _, s := range shared {
		if p := readVCard(s.GetVcard()); len(c.Contacts) < maxSharedContacts {
			if name := clean(s.GetDisplayName()); name != "" {
				p.Name = name
			}
			if p.Name != "" || len(p.Phones) > 0 {
				c.Contacts = append(c.Contacts, p)
			}
		}
	}
	return c
}

// text is the line for the chat list, search and drafts.
func (c card) text(m *waProto.Message) string {
	if live := unwrapped(m).GetLiveLocationMessage(); live != nil {
		return live.GetCaption()
	}
	var parts []string
	if l := c.Location; l != nil {
		parts = append(parts, l.Name)
		if l.Address != l.Name {
			parts = append(parts, l.Address)
		}
	}
	for _, p := range c.Contacts {
		if p.Name == "" {
			p.Name = p.Phones[0].Number
		}
		parts = append(parts, p.Name)
	}
	return strings.Join(strings.FieldsFunc(strings.Join(parts, "\x00"), func(r rune) bool { return r == 0 }), ", ")
}

// SetCard keeps the card with its message, under the same rule of ownership as
// every other write.
func (store *MessageStore) SetCard(id, chatJID, sender string, mine bool, c card) error {
	if c.Location == nil && len(c.Contacts) == 0 {
		return nil
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = store.db.Exec(`UPDATE messages SET card = $5 WHERE id = $1 AND chat_jid = $2 AND `+authoredBy("$4", "$3"), id, chatJID, sender, mine, string(raw))
	return err
}

var vcardType = regexp.MustCompile(`(?i)\b(cell|mobile|work|home|main|iphone)\b`)
var vcardUnescape = strings.NewReplacer(`\n`, " ", `\N`, " ", `\,`, ",", `\;`, ";", `\\`, `\`)
var vcardEscape = strings.NewReplacer("\r", "", "\n", `\n`, ",", `\,`, ";", `\;`, `\`, `\\`)

// readVCard takes what a contact sheet shows: name, company, numbers, emails.
func readVCard(raw string) (p person) {
	raw = strings.ReplaceAll(pgText(raw), "\r\n", "\n")
	raw = strings.NewReplacer("\n ", "", "\n\t", "", "=\n", "").Replace(raw)
	labels, groups := map[string]string{}, []string{}
	for _, line := range strings.Split(raw, "\n") {
		head, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		name, params, _ := strings.Cut(head, ";")
		group, bare, grouped := strings.Cut(name, ".")
		if !grouped {
			group, bare = "", name
		}
		if strings.Contains(strings.ToUpper(params), "QUOTED-PRINTABLE") {
			if b, err := io.ReadAll(quotedprintable.NewReader(strings.NewReader(value))); err == nil {
				value = string(b)
			}
		}
		if strings.EqualFold(bare, "ORG") { // Company;Department
			value, _, _ = strings.Cut(strings.ReplaceAll(value, `\;`, "\x01"), ";")
			value = strings.ReplaceAll(value, "\x01", ";")
		}
		value = clean(vcardUnescape.Replace(value))
		if value == "" {
			continue
		}
		switch strings.ToUpper(bare) {
		case "FN":
			p.Name = value
		case "ORG":
			p.Org = value
		case "EMAIL":
			if len(p.Emails) < 10 {
				p.Emails = append(p.Emails, value)
			}
		case "TEL":
			if len(p.Phones) == 20 {
				continue
			}
			n := phone{Number: value}
			for _, param := range strings.Split(params, ";") {
				if k, v, _ := strings.Cut(param, "="); strings.EqualFold(k, "waid") {
					n.WA = v
				} else if kind := strings.ToLower(vcardType.FindString(param)); kind != "" && n.Label == "" {
					n.Label = strings.ToUpper(kind[:1]) + kind[1:]
				}
			}
			if !regexp.MustCompile(`^[0-9]{5,20}$`).MatchString(n.WA) {
				n.WA = ""
			}
			p.Phones, groups = append(p.Phones, n), append(groups, group)
		case "X-ABLABEL":
			labels[group] = strings.Trim(value, "_$!<>")
		}
	}
	for i, group := range groups {
		if label := labels[group]; group != "" && label != "" {
			p.Phones[i].Label = label
		}
	}
	return p
}

func (p person) vcard() string {
	name := vcardEscape.Replace(p.Name)
	out := "BEGIN:VCARD\nVERSION:3.0\nN:;" + name + ";;;\nFN:" + name + "\n"
	if p.Org != "" {
		out += "ORG:" + vcardEscape.Replace(p.Org) + ";\n"
	}
	for _, n := range p.Phones {
		out += "TEL"
		if n.Label != "" {
			out += ";type=" + vcardType.FindString(n.Label)
		}
		if n.WA != "" {
			out += ";waid=" + n.WA
		}
		out += ":" + vcardEscape.Replace(n.Number) + "\n"
	}
	for _, e := range p.Emails {
		out += "EMAIL:" + vcardEscape.Replace(e) + "\n"
	}
	return out + "END:VCARD"
}

// message is the card as WhatsApp sends it. Only a forwarded place has a map
// picture: making one would give the position to an outside map service.
func (c card) message() (*waProto.Message, error) {
	if l := c.Location; l != nil {
		if !l.valid() || len(c.Contacts) > 0 {
			return nil, errors.New("this location cannot be sent")
		}
		m := &waProto.LocationMessage{DegreesLatitude: &l.Lat, DegreesLongitude: &l.Lng, JPEGThumbnail: mapPicture(l.Thumb)}
		if l.Name != "" {
			m.Name = &l.Name
		}
		if l.Address != "" {
			m.Address = &l.Address
		}
		if l.Accuracy > 0 {
			m.AccuracyInMeters = &l.Accuracy
		}
		return &waProto.Message{LocationMessage: m}, nil
	}
	if len(c.Contacts) == 0 || len(c.Contacts) > maxSharedContacts {
		return nil, errors.New("a location or up to 100 contacts are required")
	}
	var shared []*waProto.ContactMessage
	for _, p := range c.Contacts {
		if clean(p.Name) == "" || len(p.Phones) == 0 {
			return nil, errors.New("every contact needs a name and a number")
		}
		shared = append(shared, &waProto.ContactMessage{DisplayName: proto.String(p.Name), Vcard: proto.String(p.vcard())})
	}
	if len(shared) == 1 {
		return &waProto.Message{ContactMessage: shared[0]}, nil
	}
	return &waProto.Message{ContactsArrayMessage: &waProto.ContactsArrayMessage{
		DisplayName: proto.String(fmt.Sprintf("%d contacts", len(shared))), Contacts: shared}}, nil
}

// handleSendCard is POST /api/send-card {recipient, location | contacts}. Like
// stickers it has its own path, so a bridge without it answers 404.
func handleSendCard(client *whatsmeow.Client, store *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Recipient string `json:"recipient"`
			// Live marks a live location. Sequence and MessageID repeat one with a
			// newer place. Whether phones then move the pin is not proven.
			Live      bool   `json:"live"`
			Sequence  int64  `json:"sequence"`
			MessageID string `json:"message_id"`
			card
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if _, err := req.card.message(); err != nil || req.Recipient == "" {
			http.Error(w, "recipient and a valid location or contacts are required", http.StatusBadRequest)
			return
		}
		id, err := sendCard(client, store, req.Recipient, req.card, req.Live, req.Sequence, req.MessageID)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(SendMessageResponse{Message: err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(SendMessageResponse{Success: true, Message: "Sent", MessageID: id})
	}
}

func sendCard(client *whatsmeow.Client, store *MessageStore, recipient string, c card, live bool, sequence int64, again string) (string, error) {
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
	m, err := c.message()
	if err != nil {
		return "", err
	}
	if l := c.Location; live && l != nil {
		m = &waProto.Message{LiveLocationMessage: &waProto.LiveLocationMessage{DegreesLatitude: &l.Lat, DegreesLongitude: &l.Lng,
			AccuracyInMeters: &l.Accuracy, SequenceNumber: proto.Int64(max(sequence, 1))}}
	}
	resp, err := client.SendMessage(context.Background(), to, m, whatsmeow.SendRequestExtra{ID: again})
	if err != nil {
		return "", fmt.Errorf("Error sending message: %w", err)
	}
	persistOutbound(client, store, resp.ID, to, c.text(m), cardKind(m), "", whatsmeow.UploadResponse{})
	if err := store.SetCard(resp.ID, to.String(), client.Store.ID.User, true, c); err != nil {
		fmt.Printf("[send] card of %s not kept: %v\n", resp.ID, err)
	}
	return resp.ID, nil
}
