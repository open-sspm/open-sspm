package handlers

import (
	"context"
	"errors"
	"testing"
)

func TestListPageIfMatches(t *testing.T) {
	calls := 0
	list := func(_ context.Context, offset int) ([]int, error) {
		calls++
		return []int{offset}, nil
	}

	rows, err := listPageIfMatches(t.Context(), 0, list, 0)
	if err != nil || len(rows) != 0 || calls != 0 {
		t.Fatalf("empty result: rows=%v err=%v calls=%d, want no page query", rows, err, calls)
	}

	_, _, offset := paginate(21, 99, 20)
	rows, err = listPageIfMatches(t.Context(), 21, list, offset)
	if err != nil || len(rows) != 1 || rows[0] != 20 || calls != 1 {
		t.Fatalf("last page: rows=%v err=%v calls=%d, want one query at offset 20", rows, err, calls)
	}

	queryErr := errors.New("page failed")
	_, err = listPageIfMatches(t.Context(), 1, func(context.Context, int) ([]int, error) {
		return nil, queryErr
	}, 0)
	if !errors.Is(err, queryErr) {
		t.Fatalf("page error = %v, want %v", err, queryErr)
	}
}
