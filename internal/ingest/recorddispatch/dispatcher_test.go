package recorddispatch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	canonevents "github.com/open-sspm/open-sspm/internal/events"
	"github.com/open-sspm/open-sspm/internal/records"
)

type fakeEventWriter struct {
	records []records.EventRecord
	err     error
}

func (w *fakeEventWriter) WriteEvent(_ context.Context, record records.EventRecord, _ canonevents.WriteOptions) (canonevents.WriteResult, error) {
	if w.err != nil {
		return canonevents.WriteResult{}, w.err
	}
	w.records = append(w.records, record)
	return canonevents.WriteResult{EventID: uuid.Must(uuid.NewV7()), ReceivedAt: time.Now(), Inserted: true}, nil
}

func TestDispatcherDispatchEventContract(t *testing.T) {
	t.Parallel()

	valid := records.EventRecord{
		Source:         records.SourceRef{Kind: "Okta", Name: "example.okta.com"},
		Channel:        "system_log",
		DedupeKeyValue: "provider:evt-1",
		EventType:      "user.authentication.sso",
		Category:       "okta.system_log",
		Raw:            map[string]any{"uuid": "evt-1"},
	}

	writer := &fakeEventWriter{}
	dispatcher := NewDispatcher(writer, nil)
	if _, err := dispatcher.DispatchEvent(context.Background(), valid); err != nil || len(writer.records) != 1 {
		t.Fatalf("DispatchEvent(valid) = (len=%d, err=%v), want (1, nil)", len(writer.records), err)
	}

	missingDedupe := valid
	missingDedupe.DedupeKeyValue = ""
	if _, err := dispatcher.DispatchEvent(context.Background(), missingDedupe); err == nil {
		t.Fatal("DispatchEvent(missing dedupe key) err = nil, want validation error")
	}

	wantErr := errors.New("write failed")
	if _, err := NewDispatcher(&fakeEventWriter{err: wantErr}, nil).DispatchEvent(context.Background(), valid); !errors.Is(err, wantErr) {
		t.Fatalf("DispatchEvent(writer error) err = %v, want %v", err, wantErr)
	}
}
