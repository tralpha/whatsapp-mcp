// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

func (cli *Client) getBroadcastListParticipants(ctx context.Context, jid types.JID, recipients []types.JID) ([]types.JID, error) {
	var list []types.JID
	var err error
	if jid == types.StatusBroadcastJID && len(recipients) > 0 {
		// Vita patch: explicit recipients (a status reaction goes to the poster only).
		list = append(list, recipients...)
	} else if jid == types.StatusBroadcastJID {
		list, err = cli.getStatusBroadcastRecipients(ctx)
	} else {
		return nil, ErrBroadcastListUnsupported
	}
	if err != nil {
		return nil, err
	}
	ownID := cli.getOwnID().ToNonAD()
	if ownID.IsEmpty() {
		return nil, ErrNotLoggedIn
	}

	selfIndex := -1
	for i, participant := range list {
		if participant.User == ownID.User || participant.User == cli.getOwnLID().User {
			selfIndex = i
			break
		}
	}
	if selfIndex < 0 {
		list = append(list, ownID)
	}
	return list, nil
}

// StatusExtraExclude, when set, names extra people to keep off every status
// on top of the account's own privacy setting (Vita patch).
var StatusExtraExclude func(ctx context.Context) []types.JID

func (cli *Client) getStatusBroadcastRecipients(ctx context.Context) ([]types.JID, error) {
	statusPrivacyOptions, err := cli.GetStatusPrivacy(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get status privacy: %w", err)
	}
	statusPrivacy := statusPrivacyOptions[0]
	var extra []types.JID
	if StatusExtraExclude != nil {
		extra = StatusExtraExclude(ctx)
	}
	if statusPrivacy.Type == types.StatusPrivacyTypeWhitelist {
		// Whitelist mode, just return the list (minus the Vita extra excludes)
		if len(extra) == 0 {
			return statusPrivacy.List, nil
		}
		drop := make(map[types.JID]struct{})
		for _, jid := range extra {
			drop[jid.ToNonAD()] = struct{}{}
			if alt := cli.altLIDOrPN(ctx, jid.ToNonAD()); !alt.IsEmpty() {
				drop[alt] = struct{}{}
			}
		}
		var kept []types.JID
		for _, jid := range statusPrivacy.List {
			_, a := drop[jid.ToNonAD()]
			_, b := drop[cli.altLIDOrPN(ctx, jid.ToNonAD())]
			if !a && !b {
				kept = append(kept, jid)
			}
		}
		return kept, nil
	}

	// Blacklist or all contacts mode. Find all contacts from database, then filter them appropriately.
	contacts, err := cli.Store.Contacts.GetAllContacts(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get contact list from db: %w", err)
	}

	// Vita patch (2026-11-08): the exclude list can name a person by LID while the
	// contact store keys them by phone number (or the reverse), and a literal match
	// would have sent statuses to 19 of 23 excluded people. Index both forms from
	// the stored LID<->PN pairs. If any excluded person's other form is unknown,
	// every contact whose other form is unknown is withheld (fail closed). No server
	// lookups: bulk usync for ~1800 contacts was rate limited (429).
	blacklist := make(map[types.JID]struct{})
	unresolvedExcluded := false // an excluded person whose other form (LID or PN) is unknown
	excludeSrc := extra
	if statusPrivacy.Type == types.StatusPrivacyTypeBlacklist {
		excludeSrc = append(append([]types.JID{}, statusPrivacy.List...), extra...)
	}
	{
		for _, jid := range excludeSrc {
			jid = jid.ToNonAD()
			blacklist[jid] = struct{}{}
			if alt := cli.altLIDOrPN(ctx, jid); !alt.IsEmpty() {
				blacklist[alt] = struct{}{}
			} else {
				unresolvedExcluded = true
			}
		}
	}

	var contactsArray []types.JID
	for jid, contact := range contacts {
		jid = jid.ToNonAD()
		_, isBlacklisted := blacklist[jid]
		if !isBlacklisted && len(blacklist) > 0 {
			alt := cli.altLIDOrPN(ctx, jid)
			if !alt.IsEmpty() {
				_, isBlacklisted = blacklist[alt]
			} else if unresolvedExcluded {
				isBlacklisted = true // either form unknown: cannot prove this is not an excluded person
			}
		}
		if isBlacklisted {
			continue
		}
		// TODO should there be a better way to separate contacts and found push names in the db?
		if len(contact.FullName) > 0 {
			contactsArray = append(contactsArray, jid)
		}
	}
	return contactsArray, nil
}

var DefaultStatusPrivacy = []types.StatusPrivacy{{
	Type:      types.StatusPrivacyTypeContacts,
	IsDefault: true,
}}

// GetStatusPrivacy gets the user's status privacy settings (who to send status broadcasts to).
//
// There can be multiple different stored settings, the first one is always the default.
func (cli *Client) GetStatusPrivacy(ctx context.Context) ([]types.StatusPrivacy, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "status",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "privacy",
		}},
	})
	if err != nil {
		if errors.Is(err, ErrIQNotFound) {
			return DefaultStatusPrivacy, nil
		}
		return nil, err
	}
	privacyLists := resp.GetChildByTag("privacy")
	var outputs []types.StatusPrivacy
	for _, list := range privacyLists.GetChildren() {
		if list.Tag != "list" {
			continue
		}

		ag := list.AttrGetter()
		var out types.StatusPrivacy
		out.IsDefault = ag.OptionalBool("default")
		out.Type = types.StatusPrivacyType(ag.String("type"))
		children := list.GetChildren()
		if len(children) > 0 {
			out.List = make([]types.JID, 0, len(children))
			for _, child := range children {
				jid, ok := child.Attrs["jid"].(types.JID)
				if child.Tag == "user" && ok {
					out.List = append(out.List, jid)
				}
			}
		}
		outputs = append(outputs, out)
		if out.IsDefault {
			// Move default to always be first in the list
			outputs[len(outputs)-1] = outputs[0]
			outputs[0] = out
		}
		if len(ag.Errors) > 0 {
			return nil, ag.Error()
		}
	}
	if len(outputs) == 0 {
		return DefaultStatusPrivacy, nil
	}
	return outputs, nil
}

// altLIDOrPN returns the stored LID for a phone-number JID, or the phone number
// for a LID (Vita patch). Empty when no mapping is known.
func (cli *Client) altLIDOrPN(ctx context.Context, jid types.JID) types.JID {
	var alt types.JID
	var err error
	switch jid.Server {
	case types.HiddenUserServer:
		alt, err = cli.Store.LIDs.GetPNForLID(ctx, jid)
	case types.DefaultUserServer:
		alt, err = cli.Store.LIDs.GetLIDForPN(ctx, jid)
	}
	if err != nil {
		return types.JID{}
	}
	return alt
}
