package cli

import (
	"context"
	"reflect"
	"testing"

	"encoding/json/jsontext"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration/defaults"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
)

type namedString string

// schemaProbe is the struct typeObject is exercised against: a member JSON never
// names, an untagged member, a pointer, a named primitive, a map of structs,
// a secret, a slice of secrets, an opaque value and a kind no JSON schema has.
type schemaProbe struct {
	Hidden  string                     `json:"-"`
	NoName  string                     // no json name: not a member
	Config  jsontext.Value             `json:"config"`
	Ptr     *schemaProbeLeaf           `json:"ptr"`
	Scalar  *int                       `json:"scalar"`
	Named   namedString                `json:"named"`
	MapLeaf map[string]schemaProbeLeaf `json:"map_leaf"`
	Secret  configuration.Secret       `json:"secret"`
	Secrets []configuration.Secret     `json:"secrets"`
	Odd     chan int                   `json:"odd"`
}

type schemaProbeLeaf struct {
	Leaf string `json:"leaf" required:"true"`
}

func distributionSchema(t *testing.T) map[string]any {
	t.Helper()
	reg := distribution()
	docs, err := configuration.DefaultsDocuments([][]byte{defaults.Defaults})
	if err != nil {
		t.Fatal(err)
	}
	defs, err := configuration.LoadDefaults(reg, docs)
	if err != nil {
		t.Fatal(err)
	}
	return configSchema(reg, defs)
}

func findOneOfByType(t *testing.T, schema map[string]any, want string) map[string]any {
	t.Helper()
	alts, ok := schema["oneOf"].([]any)
	if !ok {
		t.Fatalf("schema has no oneOf alternatives: %v", schema)
	}
	for _, raw := range alts {
		alt, _ := raw.(map[string]any)
		props, _ := alt["properties"].(map[string]any)
		typ, _ := props["type"].(map[string]any)
		if typ["const"] == want {
			return alt
		}
	}
	t.Fatalf("no oneOf alternative with type %q", want)
	return nil
}

// TestTypeObjectSkipsWhatIsNotAMember: only an exported member with a JSON name
// is a member, a pointer type is the type it points at, named primitives keep
// their underlying JSON type, slices of secrets carry x-secret, and opaque or
// unsupported kinds stay unconstrained.
func TestTypeObjectSkipsWhatIsNotAMember(t *testing.T) {
	block := jsontext.Value(`{"config":{"any":true},"ptr":{"leaf":"v"},"secret":{"file":"/k"},"odd":{}}`)
	got := typeObject(reflect.TypeFor[schemaProbe](), block, false)
	props, _ := got["properties"].(map[string]any)
	for _, absent := range []string{"Hidden", "NoName"} {
		if _, ok := props[absent]; ok {
			t.Errorf("typeObject kept the member %q: %v", absent, props)
		}
	}
	for _, present := range []string{"config", "ptr", "scalar", "named", "map_leaf", "secret", "secrets", "odd"} {
		if _, ok := props[present]; !ok {
			t.Errorf("typeObject dropped the member %q: %v", present, props)
		}
	}
	ptr, _ := props["ptr"].(map[string]any)
	if ptr["type"] != "object" {
		t.Errorf("a pointer member is not the object it points at: %v", ptr)
	}
	scalar, _ := props["scalar"].(map[string]any)
	if scalar["type"] != "integer" {
		t.Errorf("*int = %v, want type integer", scalar)
	}
	named, _ := props["named"].(map[string]any)
	if named["type"] != "string" {
		t.Errorf("namedString = %v, want type string", named)
	}
	mapLeaf, _ := props["map_leaf"].(map[string]any)
	if mapLeaf["type"] != "object" {
		t.Errorf("map[string]struct = %v, want type object", mapLeaf)
	}
	if add, _ := mapLeaf["additionalProperties"].(map[string]any); add["type"] != "object" {
		t.Errorf("map[string]struct additionalProperties = %v, want object", add)
	}
	raw, _ := props["config"].(map[string]any)
	if _, described := raw["type"]; described {
		t.Errorf("an opaque value was described as a JSON type: %v", raw)
	}
	secret, _ := props["secret"].(map[string]any)
	if secret["x-secret"] != true {
		t.Errorf("a secret member is not described as one: %v", secret)
	}
	secrets, _ := props["secrets"].(map[string]any)
	if secrets["type"] != "array" || secrets["x-secret"] != true {
		t.Errorf("[]configuration.Secret = %v, want array with x-secret: true", secrets)
	}
	odd, _ := props["odd"].(map[string]any)
	if _, described := odd["type"]; described {
		t.Errorf("a kind no schema has was described as a JSON type: %v", odd)
	}
}

// TestSchemaForKindOfAnUndeclaredType: a named type without a special case
// accepts any JSON value when unsupported, and unwraps pointers.
func TestSchemaForKindOfAnUndeclaredType(t *testing.T) {
	if got := schemaForKind(reflect.TypeFor[chan int](), nil, false); len(got) != 0 {
		t.Errorf("schemaForKind(chan int) = %v, want an empty schema", got)
	}
	if got := schemaForKind(reflect.TypeFor[*schemaProbeLeaf](), nil, false); got["type"] != "object" {
		t.Errorf("schemaForKind(*leaf) = %v, want an object", got)
	}
	if got := schemaForKind(reflect.TypeFor[configuration.Secret](), nil, false); got["x-secret"] != true {
		t.Errorf("schemaForKind(configuration.Secret) = %v, want a secret object", got)
	}
	if got := typeObject(reflect.TypeFor[*schemaProbeLeaf](), nil, false); got["type"] != "object" {
		t.Errorf("typeObject(*leaf) = %v, want the object it points at", got)
	}
}

// TestInstanceAlternativesOfAKindWithNoType: a section with no registered type
// is still an object the decoder reads — the envelope, nothing more.
func TestInstanceAlternativesOfAKindWithNoType(t *testing.T) {
	got := instanceAlternatives(reflect.TypeFor[configuration.Instance](), nil, instances.NewRegistry(), nil)
	if got["type"] != "object" {
		t.Fatalf("instanceAlternatives = %v, want an object", got)
	}
	if _, ok := got["oneOf"]; ok {
		t.Errorf("a kind with no type offered alternatives: %v", got)
	}
}

// TestConfigSchemaEmptyRegistry exercises the non-oneOf fallback of overlayProp
// when no storage types are registered.
func TestConfigSchemaEmptyRegistry(t *testing.T) {
	root := configSchema(instances.NewRegistry(), nil)
	props, _ := root["properties"].(map[string]any)
	storages, _ := props["storages"].(map[string]any)
	add, _ := storages["additionalProperties"].(map[string]any)
	addProps, _ := add["properties"].(map[string]any)
	ret, _ := addProps["retention"].(map[string]any)
	if ret["additionalProperties"] != false {
		t.Errorf("empty-registry storages.*.retention = %v, want additionalProperties: false", ret)
	}
}

// TestPluginConfigSchemaOfUnregisteredOrFieldlessType: an unregistered or
// fieldless config produces an empty schema.
func TestPluginConfigSchemaOfUnregisteredOrFieldlessType(t *testing.T) {
	if got := pluginConfigSchema(instances.NewRegistry(), instances.Descriptor{}, nil); len(got) != 0 {
		t.Errorf("pluginConfigSchema of an unregistered type = %v, want an empty schema", got)
	}
	reg := instances.NewRegistry()
	err := instances.Register(reg, instances.NewKind[struct{}]("probe"), instances.FactorySpec[struct{}, struct{}]{
		Type:    "empty",
		Summary: "empty",
		Example: []byte(`{}`),
		New:     func(context.Context, struct{}, instances.Deps) (struct{}, error) { return struct{}{}, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := pluginConfigSchema(reg, instances.Descriptor{Kind: "probe", Type: "empty"}, nil); len(got) != 0 {
		t.Errorf("pluginConfigSchema of a fieldless type = %v, want an empty schema", got)
	}
}

// TestConfigSchemaUnifiedReflection checks the real distribution schema for
// named primitive types (source/k3s_state.integrity_check), secret slices
// (processor/age.identities), stage.sources, storages.*.retention, and
// plugins.config (including discovery/kubernetes_labels pods[] and volumes[]).
func TestConfigSchemaUnifiedReflection(t *testing.T) {
	root := distributionSchema(t)
	props, _ := root["properties"].(map[string]any)

	// source/k3s_state.integrity_check gets type "string" via reflect.String.
	sources, _ := props["sources"].(map[string]any)
	srcAlts, _ := sources["additionalProperties"].(map[string]any)
	k3s := findOneOfByType(t, srcAlts, "k3s_state")
	k3sProps, _ := k3s["properties"].(map[string]any)
	k3sCfg, _ := k3sProps["config"].(map[string]any)
	k3sCfgProps, _ := k3sCfg["properties"].(map[string]any)
	ic, _ := k3sCfgProps["integrity_check"].(map[string]any)
	if ic["type"] != "string" {
		t.Errorf("source/k3s_state.integrity_check = %v, want type string", ic)
	}

	// processor/age.identities keeps x-secret: true on the array schema.
	processors, _ := props["processors"].(map[string]any)
	procAlts, _ := processors["additionalProperties"].(map[string]any)
	age := findOneOfByType(t, procAlts, "age")
	ageProps, _ := age["properties"].(map[string]any)
	ageCfg, _ := ageProps["config"].(map[string]any)
	ageCfgProps, _ := ageCfg["properties"].(map[string]any)
	identities, _ := ageCfgProps["identities"].(map[string]any)
	if identities["type"] != "array" || identities["x-secret"] != true {
		t.Errorf("processor/age.identities = %v, want array with x-secret: true", identities)
	}

	// stage.sources carries the same oneOf alternatives and instance.source defaults.
	stage, _ := props["stage"].(map[string]any)
	stageProps, _ := stage["properties"].(map[string]any)
	stageSources, _ := stageProps["sources"].(map[string]any)
	stageSrcAlts, _ := stageSources["additionalProperties"].(map[string]any)
	stageK3s := findOneOfByType(t, stageSrcAlts, "k3s_state")
	stageK3sProps, _ := stageK3s["properties"].(map[string]any)
	rateLimit, _ := stageK3sProps["rate_limit"].(map[string]any)
	if _, hasDefault := rateLimit["default"]; !hasDefault {
		t.Errorf("stage.sources rate_limit missing instance.source default: %v", rateLimit)
	}

	// storages.*.retention has additionalProperties: false and every model.RunKindValues key.
	storages, _ := props["storages"].(map[string]any)
	stAlts, _ := storages["additionalProperties"].(map[string]any)
	local := findOneOfByType(t, stAlts, "local")
	localProps, _ := local["properties"].(map[string]any)
	ret, _ := localProps["retention"].(map[string]any)
	if ret["additionalProperties"] != false {
		t.Errorf("storages.*.retention additionalProperties = %v, want false", ret["additionalProperties"])
	}
	retProps, _ := ret["properties"].(map[string]any)
	for _, rk := range model.RunKindValues {
		rkSchema, ok := retProps[rk.Value].(map[string]any)
		if !ok {
			t.Fatalf("storages.*.retention missing run kind %q", rk.Value)
		}
		for _, typ := range []string{"gfs", "keep_last", "keep_versions"} {
			findOneOfByType(t, rkSchema, typ)
		}
	}

	// plugins.config has additionalProperties: false, factory & provider partial schemas,
	// and pods[] / volumes[] under discovery/kubernetes_labels.
	plugins, _ := props["plugins"].(map[string]any)
	pluginsProps, _ := plugins["properties"].(map[string]any)
	pcfg, _ := pluginsProps["config"].(map[string]any)
	if pcfg["additionalProperties"] != false {
		t.Errorf("plugins.config additionalProperties = %v, want false", pcfg["additionalProperties"])
	}
	pcfgProps, _ := pcfg["properties"].(map[string]any)
	for _, id := range []string{"lifecycle", "reporting", "source/k3s_state", "discovery/kubernetes_labels"} {
		entry, ok := pcfgProps[id].(map[string]any)
		if !ok {
			t.Fatalf("plugins.config missing %q", id)
		}
		req, _ := entry["required"].([]string)
		if len(req) != 0 {
			t.Errorf("plugins.config.%s required = %v, want empty (partial mode)", id, req)
		}
	}
	kl, _ := pcfgProps["discovery/kubernetes_labels"].(map[string]any)
	klProps, _ := kl["properties"].(map[string]any)
	for _, elemKey := range []string{"pods[]", "volumes[]"} {
		elem, ok := klProps[elemKey].(map[string]any)
		if !ok {
			t.Fatalf("discovery/kubernetes_labels missing %q", elemKey)
		}
		if elem["type"] != "object" || elem["additionalProperties"] != false {
			t.Errorf("discovery/kubernetes_labels.%s = %v, want strict object", elemKey, elem)
		}
		req, _ := elem["required"].([]string)
		if len(req) != 0 {
			t.Errorf("discovery/kubernetes_labels.%s required = %v, want empty (partial mode)", elemKey, req)
		}
		eProps, _ := elem["properties"].(map[string]any)
		phase, _ := eProps["phase"].(map[string]any)
		if _, hasDefault := phase["default"]; !hasDefault {
			t.Errorf("discovery/kubernetes_labels.%s.phase missing default: %v", elemKey, phase)
		}
	}

	// plugins.config["processor/age"].properties["identities[]"] keeps x-secret and omits required.
	agePartial, ok := pcfgProps["processor/age"].(map[string]any)
	if !ok {
		t.Fatalf("plugins.config missing processor/age")
	}
	agePartialProps, _ := agePartial["properties"].(map[string]any)
	idElem, ok := agePartialProps["identities[]"].(map[string]any)
	if !ok {
		t.Fatalf("plugins.config[processor/age] missing identities[]")
	}
	if idElem["type"] != "object" || idElem["additionalProperties"] != false || idElem["x-secret"] != true {
		t.Errorf("plugins.config[processor/age].identities[] = %v, want strict secret object", idElem)
	}
	if _, hasReq := idElem["required"]; hasReq {
		t.Errorf("plugins.config[processor/age].identities[] should omit required in partial mode: %v", idElem)
	}
}

// TestPartialLeafAndNonStructPluginConfigs verifies that opaque leaf structs
// (like configuration.Template) do not emit name[] in partial mode, while
// plugins.config returns {} for fieldless structs and the map schema for
// non-struct configs.
func TestPartialLeafAndNonStructPluginConfigs(t *testing.T) {
	type probe struct {
		Templates []configuration.Template `json:"templates"`
	}
	partial := typeObject(reflect.TypeFor[probe](), nil, true)
	props, _ := partial["properties"].(map[string]any)
	if _, ok := props["templates[]"]; ok {
		t.Errorf("partial schema emitted templates[] for opaque leaf struct: %v", props["templates[]"])
	}
	tmpls, _ := props["templates"].(map[string]any)
	if tmpls["type"] != "array" {
		t.Errorf("templates = %v, want array", tmpls)
	}

	reg := instances.NewRegistry()
	if err := instances.Register(reg, instances.NewKind[struct{}]("probe"), instances.FactorySpec[struct{}, struct{}]{
		Type:    "empty",
		Summary: "empty",
		Example: []byte(`{}`),
		New:     func(context.Context, struct{}, instances.Deps) (struct{}, error) { return struct{}{}, nil },
	}); err != nil {
		t.Fatal(err)
	}
	if err := instances.Register(reg, instances.NewKind[struct{}]("probe"), instances.FactorySpec[map[string]jsontext.Value, struct{}]{
		Type:    "mapped",
		Summary: "mapped",
		Example: []byte(`{}`),
		New: func(context.Context, map[string]jsontext.Value, instances.Deps) (struct{}, error) {
			return struct{}{}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	pcfg := pluginsConfigSchema(reg, reg.Descriptors(), nil)
	pcfgProps, _ := pcfg["properties"].(map[string]any)
	if empty, ok := pcfgProps["probe/empty"].(map[string]any); !ok || len(empty) != 0 {
		t.Errorf("plugins.config[probe/empty] = %v, want empty schema {}", pcfgProps["probe/empty"])
	}
	mapped, ok := pcfgProps["probe/mapped"].(map[string]any)
	if !ok || mapped["type"] != "object" {
		t.Fatalf("plugins.config[probe/mapped] = %v, want map object schema", pcfgProps["probe/mapped"])
	}
	if add, ok := mapped["additionalProperties"].(map[string]any); !ok || len(add) != 0 {
		t.Errorf("plugins.config[probe/mapped].additionalProperties = %v, want open schema {}", mapped["additionalProperties"])
	}
}
