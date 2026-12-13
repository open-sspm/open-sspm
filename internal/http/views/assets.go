package views

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/a-h/templ"
)

// FrontendAssetVersion is the default asset version used when the HTTP server
// has not computed a content fingerprint from the static assets directory.
const FrontendAssetVersion = "20260713-askbar"

// versionedAppModules were cached before static responses required
// revalidation. The import map pins every way of importing them to one
// versioned URL so browsers never load a stale or duplicate module instance.
var versionedAppModules = []string{
	"htmx.js",
	"components/askbar.js",
	"components/registry.js",
}

type assetVersionState struct {
	version        string
	escapedVersion string
	importMapJSON  string
	importMapComp  templ.Component
	cspSource      string
}

var currentAssetState atomic.Pointer[assetVersionState]

func init() {
	currentAssetState.Store(newAssetVersionState(FrontendAssetVersion))
}

func newAssetVersionState(version string) *assetVersionState {
	version = strings.TrimSpace(version)
	if version == "" {
		version = FrontendAssetVersion
	}
	escaped := url.QueryEscape(version)
	rawJSON := buildAppImportMapForVersion(escaped)
	sum := sha256.Sum256([]byte(rawJSON))
	return &assetVersionState{
		version:        version,
		escapedVersion: escaped,
		importMapJSON:  rawJSON,
		importMapComp:  templ.Raw(`<script type="importmap">` + rawJSON + `</script>`),
		cspSource:      "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'",
	}
}

// SetStaticAssetVersion updates the active asset version (typically a content
// fingerprint computed at startup from the static assets directory) and
// refreshes the cached import map and CSP script-src hash atomically.
func SetStaticAssetVersion(version string) {
	version = strings.TrimSpace(version)
	if version == "" {
		version = FrontendAssetVersion
	}
	if cur := currentAssetState.Load(); cur != nil && cur.version == version {
		return
	}
	currentAssetState.Store(newAssetVersionState(version))
}

// CurrentStaticAssetVersion returns the active static asset version string.
func CurrentStaticAssetVersion() string {
	return currentAssetState.Load().version
}

func StaticAssetURL(path string) string {
	return path + "?v=" + currentAssetState.Load().escapedVersion
}

func AppImportMapScript() templ.Component {
	return currentAssetState.Load().importMapComp
}

// AppImportMapCSPSource returns the CSP script-src hash source for the inline
// import map, so the policy always matches the rendered script.
func AppImportMapCSPSource() string {
	return currentAssetState.Load().cspSource
}

// appImportMap relies on json.Marshal escaping <, >, and & so the payload
// cannot terminate the surrounding script element.
func appImportMap() string {
	return currentAssetState.Load().importMapJSON
}

func buildAppImportMapForVersion(escapedVersion string) string {
	imports := map[string]string{"open-sspm-app/": "/static/app/"}
	for _, module := range versionedAppModules {
		versioned := "/static/app/" + module + "?v=" + escapedVersion
		imports["open-sspm-app/"+module] = versioned
		imports["/static/app/"+module] = versioned
	}
	b, err := json.Marshal(map[string]any{"imports": imports})
	if err != nil {
		return `{"imports":{"open-sspm-app/":"/static/app/"}}`
	}
	return string(b)
}
