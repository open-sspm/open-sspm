package views

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"golang.org/x/net/html"
)

func componentText(t *testing.T, component templ.Component) string {
	t.Helper()
	var output bytes.Buffer
	if err := component.Render(t.Context(), &output); err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	tokens := html.NewTokenizer(&output)
	for tk := tokens.Next(); tk != html.ErrorToken; tk = tokens.Next() {
		if tk == html.TextToken {
			text.Write(tokens.Text())
		}
	}
	if err := tokens.Err(); err != io.EOF {
		t.Fatal(err)
	}
	return text.String()
}

func TestBreakableTextPreservesVisibleText(t *testing.T) {
	t.Parallel()
	for _, value := range []string{
		"", "plain", "demo.user001+contractor@example.com", "entra_application:0000/1",
		"...", `<script>alert("x")</script>@a.b`, "Aarón@exämple.com", "a&b_@.c+",
	} {
		if got := componentText(t, breakableText(value)); got != value {
			t.Errorf("rendered %q as %q", value, got)
		}
	}
}

func TestBreakableParts(t *testing.T) {
	t.Parallel()
	for value, want := range map[string][]string{
		"a.b@c.com":            {"a", ".b@", "c", ".com"},
		"org:team_2/project+1": {"org:", "team_", "2/", "project+", "1"},
		"Élodie@.fr":           {"Élodie@", ".fr"},
	} {
		if got := breakableParts(value); !slices.Equal(got, want) {
			t.Errorf("preferred wraps for %q = %q, want %q", value, got, want)
		}
	}
}
