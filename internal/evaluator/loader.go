package evaluator

import (
	"fmt"
	"strings"
	"sync"

	osspecv2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/spec/v2"
)

var (
	builtinRegistryOnce sync.Once
	builtinRegistry     *Registry
	builtinRegistryErr  error
)

type domainSchemaKey struct {
	domain Domain
	schema string
}

type Registry struct {
	packs         []CompiledPack
	packsByTarget map[domainSchemaKey][]CompiledPack
}

type CompiledPack struct {
	Policy    PolicyPack
	evaluator entityPolicyEvaluator
}

func LoadBuiltin() (*Registry, error) {
	return LoadPolicyPacks(specPolicyPacks())
}

func BuiltinRegistry() (*Registry, error) {
	builtinRegistryOnce.Do(func() {
		builtinRegistry, builtinRegistryErr = LoadBuiltin()
	})
	return builtinRegistry, builtinRegistryErr
}

func LoadPolicyPacks(packs []PolicyPack) (*Registry, error) {
	registry := &Registry{
		packs:         make([]CompiledPack, 0, len(packs)),
		packsByTarget: make(map[domainSchemaKey][]CompiledPack, len(packs)),
	}
	seenPackIDs := make(map[string]string, len(packs))
	for i, pack := range packs {
		name := fmt.Sprintf("entity_policy_packs[%d]", i)
		normalizePolicyPack(&pack)
		if previous := seenPackIDs[pack.Metadata.ID]; previous != "" {
			return nil, fmt.Errorf("%s: duplicate policy pack id %q also defined in %s", name, pack.Metadata.ID, previous)
		}
		seenPackIDs[pack.Metadata.ID] = name

		compiled, err := compilePack(name, pack)
		if err != nil {
			return nil, err
		}
		registry.packs = append(registry.packs, compiled)
		key := domainSchemaKey{domain: pack.Metadata.Domain, schema: pack.Inputs.Schema}
		registry.packsByTarget[key] = append(registry.packsByTarget[key], compiled)
	}
	return registry, nil
}

func (r *Registry) PackMetadatas() []PolicyMetadata {
	if r == nil {
		return nil
	}
	metadatas := make([]PolicyMetadata, 0, len(r.packs))
	for _, pack := range r.packs {
		metadatas = append(metadatas, pack.Policy.Metadata)
	}
	return metadatas
}

func (r *Registry) PackCount() int {
	if r == nil {
		return 0
	}
	return len(r.packs)
}

func specPolicyPacks() []PolicyPack {
	out := make([]PolicyPack, 0, len(osspecv2.GeneratedDescriptor.EntityPolicyPacks))
	for _, compiled := range osspecv2.GeneratedDescriptor.EntityPolicyPacks {
		out = append(out, compiled.Object.EntityPolicyPack)
	}
	return out
}

func normalizePolicyPack(pack *PolicyPack) {
	pack.Metadata.ID = strings.TrimSpace(pack.Metadata.ID)
	pack.Metadata.Version = strings.TrimSpace(pack.Metadata.Version)
	pack.Metadata.Domain = Domain(strings.ToLower(strings.TrimSpace(string(pack.Metadata.Domain))))
	pack.Inputs.Schema = strings.TrimSpace(pack.Inputs.Schema)
	pack.Policy.Engine = osspecv2.CheckEngine(strings.ToLower(strings.TrimSpace(string(pack.Policy.Engine))))
	pack.Policy.Package = strings.TrimSpace(pack.Policy.Package)
	pack.Policy.Query = strings.TrimSpace(pack.Policy.Query)
	pack.Policy.Rego = strings.TrimSpace(pack.Policy.Rego)
	pack.Policy.RegoPath = strings.TrimSpace(pack.Policy.RegoPath)
}

func compilePack(name string, pack PolicyPack) (CompiledPack, error) {
	if err := validatePolicyPack(name, pack); err != nil {
		return CompiledPack{}, err
	}
	evaluator, err := prepareEntityPolicyEvaluator(name, pack)
	if err != nil {
		return CompiledPack{}, err
	}
	return CompiledPack{
		Policy:    pack,
		evaluator: evaluator,
	}, nil
}
