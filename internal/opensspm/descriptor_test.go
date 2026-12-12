package opensspm

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	specv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
	"github.com/open-sspm/open-sspm/internal/opensspm/specassets"
)

func TestDescriptorV2_Loads(t *testing.T) {
	t.Parallel()

	desc, err := DescriptorV2()
	if err != nil {
		t.Fatalf("load generated descriptor: %v", err)
	}
	if len(desc.Rulesets) == 0 {
		t.Fatal("generated descriptor has no rulesets")
	}
}

func TestLockfileHashMatchesGeneratedDescriptor(t *testing.T) {
	t.Parallel()

	lock, err := specassets.Lockfile()
	if err != nil {
		t.Fatalf("parse lockfile: %v", err)
	}

	got := strings.TrimSpace(lock.DescriptorHash)
	want := strings.TrimSpace(specv2.GeneratedDescriptorHash)
	if got != want {
		t.Fatalf("descriptor hash mismatch: lockfile=%s computed=%s", got, want)
	}
	if strings.TrimSpace(lock.DescriptorHashAlgorithm) != strings.TrimSpace(specv2.GeneratedDescriptorHashAlgorithm) {
		t.Fatalf(
			"descriptor hash algorithm mismatch: lockfile=%s expected=%s",
			strings.TrimSpace(lock.DescriptorHashAlgorithm),
			strings.TrimSpace(specv2.GeneratedDescriptorHashAlgorithm),
		)
	}
	if filepath.IsAbs(strings.TrimSpace(lock.UpstreamRepo)) {
		t.Fatalf("lockfile upstream_repo must be a canonical repo identifier, got absolute path %q", lock.UpstreamRepo)
	}
}

func TestLockfileUpstreamMatchesGoMod(t *testing.T) {
	t.Parallel()

	lock, err := specassets.Lockfile()
	if err != nil {
		t.Fatalf("parse lockfile: %v", err)
	}

	const specModule = "github.com/open-sspm/open-sspm-spec"
	moduleVersion, replaceTarget := parseGoModModule(t, specModule)
	if moduleVersion == "" {
		t.Fatalf("missing required module version for %s", specModule)
	}
	if replaceTarget != "" {
		t.Fatalf("go.mod must not replace %s (found target %q); pin a remote module version instead", specModule, replaceTarget)
	}

	if commit, ok := pseudoVersionCommitSuffix(moduleVersion); ok {
		want := strings.TrimSpace(lock.UpstreamCommit)
		if want == "" {
			want = strings.TrimSpace(lock.UpstreamRef)
		}
		if want == "" {
			t.Fatalf("lockfile missing upstream_commit/upstream_ref to match go.mod pseudo-version")
		}
		if !strings.HasPrefix(strings.ToLower(want), strings.ToLower(commit)) {
			t.Fatalf("open-sspm-spec version mismatch: go.mod suffix=%s lockfile commit/ref=%s", commit, want)
		}
		return
	}

	want := strings.TrimSpace(lock.UpstreamRef)
	if want == "" {
		t.Fatalf("lockfile missing upstream_ref to match go.mod version")
	}
	if moduleVersion != want {
		t.Fatalf("open-sspm-spec version mismatch: go.mod=%s lockfile.upstream_ref=%s", moduleVersion, want)
	}
}

func parseGoModModule(t *testing.T, modulePath string) (version, replaceTarget string) {
	t.Helper()

	goModPath := filepath.Join(repoRootFromThisFile(t), "go.mod")
	b, err := os.ReadFile(goModPath)
	if err != nil {
		t.Fatalf("read %s: %v", goModPath, err)
	}

	inReplaceBlock := false
	for line := range strings.SplitSeq(string(b), "\n") {
		line, _, _ = strings.Cut(line, "//")
		line = strings.TrimSpace(line)
		switch line {
		case "":
			continue
		case "replace (":
			inReplaceBlock = true
			continue
		case ")":
			inReplaceBlock = false
			continue
		}

		if inReplaceBlock || strings.HasPrefix(line, "replace ") {
			entry := strings.TrimSpace(strings.TrimPrefix(line, "replace "))
			if before, after, ok := strings.Cut(entry, "=>"); ok {
				left, right := strings.Fields(before), strings.Fields(after)
				if len(left) > 0 && left[0] == modulePath && len(right) > 0 && replaceTarget == "" {
					replaceTarget = right[0]
				}
			}
			continue
		}

		if fields := strings.Fields(line); len(fields) >= 2 && fields[0] == modulePath && version == "" {
			version = fields[1]
		}
	}
	return version, replaceTarget
}

func repoRootFromThisFile(t *testing.T) string {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	for dir := filepath.Dir(thisFile); ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		if filepath.Dir(dir) == dir {
			t.Fatalf("could not find repo root (go.mod) starting from %s", thisFile)
		}
	}
}

func pseudoVersionCommitSuffix(version string) (string, bool) {
	i := strings.LastIndex(version, "-")
	if i == -1 {
		return "", false
	}
	suffix := version[i+1:]
	if len(suffix) != 12 {
		return "", false
	}
	for _, r := range suffix {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return "", false
		}
	}
	return suffix, true
}
