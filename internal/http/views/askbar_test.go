package views

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestAskBarHiddenInputsStripsQueryParam(t *testing.T) {
	t.Parallel()

	got := AskBarHiddenInputs(AskBarConfig{
		StaticHidden: []AskBarHidden{
			{Name: "tab", Value: "all"},
			{Name: " Q ", Value: "legacy-static"},
		},
		Hidden: []AskBarHidden{
			{Name: "q", Value: "legacy"},
			{Name: "state", Value: "active"},
		},
	})
	want := []AskBarHidden{
		{Name: "tab", Value: "all"},
		{Name: "state", Value: "active"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("AskBarHiddenInputs() = %+v, want %+v", got, want)
	}
}

func TestAppImportMapPinsEveryImportOfAVersionedModuleToOneURL(t *testing.T) {
	t.Parallel()

	var importMap struct {
		Imports map[string]string `json:"imports"`
	}
	if err := json.Unmarshal([]byte(appImportMap()), &importMap); err != nil {
		t.Fatalf("decode import map: %v", err)
	}
	for _, module := range versionedAppModules {
		want := StaticAssetURL("/static/app/" + module)
		for _, specifier := range []string{"open-sspm-app/" + module, "/static/app/" + module} {
			if got := importMap.Imports[specifier]; got != want {
				t.Fatalf("import map %q = %q, want %q", specifier, got, want)
			}
		}
	}
}
