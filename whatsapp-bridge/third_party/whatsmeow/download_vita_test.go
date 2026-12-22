package whatsmeow

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestDownloadCapCountsReceivedBytes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chunked" { // No Content-Length to trust.
			w.(http.Flusher).Flush()
		}
		_, _ = w.Write(make([]byte, 100))
	}))
	defer srv.Close()
	cli := &Client{mediaHTTP: srv.Client(), Log: waLog.Noop}
	for _, path := range []string{"/", "/chunked"} {
		if _, err := cli.downloadMedia(WithMaxDownload(context.Background(), 99), srv.URL+path); !errors.Is(err, ErrMediaTooLarge) {
			t.Fatalf("%s: oversize file accepted: %v", path, err)
		}
		if data, err := cli.downloadMedia(WithMaxDownload(context.Background(), 100), srv.URL+path); err != nil || len(data) != 100 {
			t.Fatalf("%s: file at the limit refused: %d %v", path, len(data), err)
		}
	}
	if data, err := cli.downloadMedia(context.Background(), srv.URL); err != nil || len(data) != 100 {
		t.Fatalf("uncapped download changed: %d %v", len(data), err)
	}
}
