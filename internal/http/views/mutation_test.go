package views

import "testing"

func TestMutationFormAttrs(t *testing.T) {
	attrs := MutationFormAttrs()
	if attrs["hx-sync"] != "this:drop" {
		t.Fatalf("hx-sync = %v, want this:drop", attrs["hx-sync"])
	}
	wantDisabled := "find button[type='submit']:not(:disabled), find input[type='submit']:not(:disabled)"
	if attrs["hx-disabled-elt"] != wantDisabled {
		t.Fatalf("hx-disabled-elt = %v, want %q", attrs["hx-disabled-elt"], wantDisabled)
	}
}

func TestScopedMutationAttrsRequiresScopeAndControls(t *testing.T) {
	for _, scope := range []string{"connector-row-okta", "#connector-row-okta"} {
		attrs := ScopedMutationAttrs(scope, "input[type='checkbox']")
		if attrs["hx-sync"] != "#connector-row-okta:drop" || attrs["hx-disabled-elt"] != "#connector-row-okta input[type='checkbox']:not(:disabled)" {
			t.Fatalf("ScopedMutationAttrs(%q) = %#v", scope, attrs)
		}
	}

	tests := []struct {
		name     string
		scope    string
		controls string
	}{
		{name: "missing scope", controls: "button"},
		{name: "missing controls", scope: "panel"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("ScopedMutationAttrs should reject an incomplete scope")
				}
			}()
			ScopedMutationAttrs(tt.scope, tt.controls)
		})
	}
}
