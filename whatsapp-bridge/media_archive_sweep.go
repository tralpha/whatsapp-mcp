package main

import (
	"context"
	"errors"
	"time"

	"go.mau.fi/whatsmeow"
	waLog "go.mau.fi/whatsmeow/util/log"
)

const (
	archiveMaxAttempts = 10
	archiveBatch       = 20
	// ponytail: a file is held in memory while it is copied; stream it if
	// larger documents ever need keeping.
	archiveMaxBytes = 100 << 20
)

// archivableChat decides which chats keep their own copy of media: every
// direct chat, and only the groups we take part in. Groups we never write in
// (or archived) mostly post adverts, and statuses and channels are never kept.
const archivableChat = `(m.chat_jid LIKE '%@s.whatsapp.net' OR m.chat_jid LIKE '%@lid'
	OR (m.chat_jid LIKE '%@g.us'
		AND EXISTS (SELECT 1 FROM messages mine WHERE mine.chat_jid = m.chat_jid
			AND mine.is_from_me AND mine.timestamp > NOW() - INTERVAL '90 days')
		AND NOT EXISTS (SELECT 1 FROM whatsmeow_chat_settings s
			WHERE s.chat_jid = m.chat_jid AND s.archived)))`

type pendingArchive struct{ id, chatJID string }

// ShouldArchive applies the same chat rule when somebody opens a file.
func (store *MessageStore) ShouldArchive(id, chatJID string) bool {
	var ok bool
	err := store.db.QueryRow(`SELECT `+archivableChat+` FROM messages m WHERE m.id = $1 AND m.chat_jid = $2`,
		id, chatJID).Scan(&ok)
	return err == nil && ok
}

// PendingArchives lists files WhatsApp should still hold and we do not, newest
// first so a fresh message never waits behind the backlog. Deleted messages are
// included: keeping those is the point. A failure waits 15 min, then 1 h, etc.
func (store *MessageStore) PendingArchives(limit int) ([]pendingArchive, error) {
	rows, err := store.db.Query(`SELECT m.id, m.chat_jid FROM messages m
		WHERE m.timestamp > NOW() - INTERVAL '30 days' AND m.archive_key IS NULL
		AND m.media_type IN ('image','video','audio','document','sticker') AND COALESCE(m.url, '') <> ''
		AND m.media_key IS NOT NULL AND m.file_length BETWEEN 1 AND $1
		AND m.archive_attempts < $2 AND (m.archive_tried_at IS NULL
			OR m.archive_tried_at < NOW() - m.archive_attempts * m.archive_attempts * INTERVAL '15 minutes')
		AND `+archivableChat+`
		ORDER BY m.timestamp DESC LIMIT $3`, archiveMaxBytes, archiveMaxAttempts, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pendingArchive
	for rows.Next() {
		var p pendingArchive
		if err := rows.Scan(&p.id, &p.chatJID); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// MarkArchiveAttempt records the try before it starts, so a file that crashes
// the bridge cannot be retried forever.
func (store *MessageStore) MarkArchiveAttempt(p pendingArchive) error {
	_, err := store.db.Exec(`UPDATE messages SET archive_attempts = archive_attempts + 1, archive_tried_at = NOW()
		WHERE id = $1 AND chat_jid = $2`, p.id, p.chatJID)
	return err
}

func (store *MessageStore) stopArchiving(p pendingArchive) error {
	_, err := store.db.Exec(`UPDATE messages SET archive_attempts = $3 WHERE id = $1 AND chat_jid = $2`,
		p.id, p.chatJID, archiveMaxAttempts)
	return err
}

// sweepArchive makes one pass. fetch downloads the file and stores it.
func sweepArchive(ctx context.Context, store *MessageStore, logger waLog.Logger, fetch func(context.Context, pendingArchive) error) (saved, failed int) {
	pending, err := store.PendingArchives(archiveBatch)
	if err != nil {
		logger.Warnf("Media archive: list pending files: %v", err)
		return 0, 0
	}
	for _, p := range pending {
		if err := store.MarkArchiveAttempt(p); err != nil {
			logger.Warnf("Media archive: record attempt: %v", err)
			return saved, failed
		}
		fileCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		err := fetch(fileCtx, p)
		cancel()
		if err != nil {
			failed++
			_ = store.StoreArchiveError(p.id, p.chatJID, err)
			// 403, 404 or 410 means WhatsApp no longer has it.
			if shouldRetryMediaDownload(err) || errors.Is(err, whatsmeow.ErrMediaTooLarge) {
				_ = store.stopArchiving(p)
			}
			continue
		}
		saved++
	}
	return saved, failed
}

// runArchiveSweep copies chat media to R2 within about a minute of arrival.
// WhatsApp drops files after roughly two weeks, sooner than we need them.
// It never asks a sender's phone to re-upload: only a person opening a file does.
func runArchiveSweep(ctx context.Context, client *whatsmeow.Client, store *MessageStore, archive mediaArchive, account string, logger waLog.Logger) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !client.IsConnected() {
			continue
		}
		saved, failed := sweepArchive(ctx, store, logger, func(ctx context.Context, p pendingArchive) error {
			_, _, _, err := fetchMediaBytes(whatsmeow.WithMaxDownload(ctx, archiveMaxBytes), client, store, nil, archive, account, p.id, p.chatJID)
			return err
		})
		if saved+failed > 0 {
			logger.Infof("Media archive: %d saved, %d failed", saved, failed)
		}
	}
}
