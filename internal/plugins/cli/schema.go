package cli

import (
	"fmt"
	"io"
	"reflect"
	"strings"

	"encoding/json/jsontext"
	json "encoding/json/v2"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/instances"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/model"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/must"
)

// schemaCommand prints the JSON Schema of one configuration file. The configuration's
// own sections are reflected from the config types the decoder reads, every
// plugin config from the descriptor of its type, and the classification of
// every field from the same two sources the check at startup uses: a
// `required:"true"` tag, or a value in the distribution's defaults document
// (printed as `default`). It is weaker in one direction on purpose: a
// constraint a descriptor does not carry — an enum living in plugin code, a
// range checked in a constructor — appears in the field's doc, not as a keyword.
func schemaCommand(opts Options, reg *instances.Registry, defs *configuration.Defaults, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("schema", stderr, func() {
		writef(stderr, "usage: %s schema\n", opts.Program)
	})
	if code, done := parseFlags(fs, args); done {
		return code
	}
	doc := configSchema(reg, defs)
	// The document is built from Go types and strings: there is nothing in it
	// JSON cannot carry.
	b := must.Do(json.Marshal(doc, jsontext.WithIndent("  "), json.Deterministic(true)))
	if _, err := fmt.Fprintf(stdout, "%s\n", b); err != nil {
		return failure(stderr, opts.Program, "schema", err)
	}
	return exitOK
}

// configSchema builds the schema of the whole file: the configuration envelope from
// reflection, each instance section as one alternative per registered type of
// its kind, every default read from the distribution's documents.
func configSchema(reg *instances.Registry, defs *configuration.Defaults) map[string]any {
	descs := reg.Descriptors()
	byKind := map[string][]instances.Descriptor{}
	for _, d := range descs {
		byKind[d.Kind] = append(byKind[d.Kind], d)
	}
	root := typeObject(reflect.TypeFor[configuration.Config](), defs.Get(""), false)
	props, _ := root["properties"].(map[string]any)
	instance := reflect.TypeFor[configuration.Instance]()
	sources := instanceMapSchema(reflect.TypeFor[configuration.SourceInstance](), byKind["source"], reg, defs)
	props["discoveries"] = instanceMapSchema(instance, byKind["discovery"], reg, defs)
	props["sources"] = sources
	props["processors"] = instanceMapSchema(instance, byKind["processor"], reg, defs)
	storages := instanceMapSchema(reflect.TypeFor[configuration.StorageInstance](), byKind["storage"], reg, defs)
	overlayProp(storages["additionalProperties"].(map[string]any), "retention", retentionMapSchema(instance, byKind["retention"], reg, defs))
	props["storages"] = storages
	props["notifiers"] = instanceMapSchema(instance, byKind["notifier"], reg, defs)
	if catalog := byKind["catalog"]; len(catalog) > 0 {
		props["catalog"] = instanceAlternatives(instance, catalog, reg, defs)
	}
	stage, _ := props["stage"].(map[string]any)
	stageProps, _ := stage["properties"].(map[string]any)
	stageProps["sources"] = sources
	plugins, _ := props["plugins"].(map[string]any)
	pluginsProps, _ := plugins["properties"].(map[string]any)
	pluginsProps["config"] = pluginsConfigSchema(reg, descs, defs)
	root["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	root["title"] = "go-cluster-backup configuration"
	root["description"] = "one configuration file as the strict decoder reads it after the distribution's defaults are merged under it: a member the schema does not list in `required` is filled from a defaults document when the file omits it"
	return root
}

// retentionMapSchema builds the storages.*.retention object keyed by every
// compiled model.RunKind value.
func retentionMapSchema(inst reflect.Type, descs []instances.Descriptor, reg *instances.Registry, defs *configuration.Defaults) map[string]any {
	props := make(map[string]any, len(model.RunKindValues))
	for _, rk := range model.RunKindValues {
		props[rk.Value] = instanceAlternatives(inst, descs, reg, defs)
	}
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           props,
	}
}

// pluginsConfigSchema builds plugins.config with partial schemas for every
// compiled factory ID and provider ID.
func pluginsConfigSchema(reg *instances.Registry, descs []instances.Descriptor, defs *configuration.Defaults) map[string]any {
	props := map[string]any{}
	for _, d := range descs {
		if t, ok := reg.ConfigType(d.Kind, d.Type); ok {
			props[d.ID] = configTypeSchema(t, defs.ConfigBlock(d.ID), true)
		}
	}
	for _, id := range reg.ProviderIDs() {
		if t, ok := reg.ProviderConfigType(id); ok {
			props[id] = configTypeSchema(t, defs.ConfigBlock(id), true)
		}
	}
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           props,
	}
}

// overlayProp replaces property name inside either every oneOf alternative or a
// plain object schema.
func overlayProp(schema map[string]any, name string, value map[string]any) {
	if alts, ok := schema["oneOf"].([]any); ok {
		for _, raw := range alts {
			alt, _ := raw.(map[string]any)
			altProps, _ := alt["properties"].(map[string]any)
			altProps[name] = value
		}
		return
	}
	p, _ := schema["properties"].(map[string]any)
	p[name] = value
}

// instanceMapSchema is the schema of one named-instance section: a map whose
// every value is one of the registered types of that kind.
func instanceMapSchema(inst reflect.Type, descs []instances.Descriptor, reg *instances.Registry, defs *configuration.Defaults) map[string]any {
	return map[string]any{"type": "object", "additionalProperties": instanceAlternatives(inst, descs, reg, defs)}
}

// instanceAlternatives is one JSON Schema alternative per registered type: the
// instance's own fields, its type pinned by const, and its config reflected from
// the registry's Go type — the classification of the envelope fields coming from
// the kind's `instance` block, the config's from the type's plugin block.
func instanceAlternatives(inst reflect.Type, descs []instances.Descriptor, reg *instances.Registry, defs *configuration.Defaults) map[string]any {
	if len(descs) == 0 {
		return typeObject(inst, nil, false)
	}
	base := typeObject(inst, defs.InstanceBlock(descs[0].Kind), false)
	baseProps, _ := base["properties"].(map[string]any)
	required, _ := base["required"].([]string)
	alternatives := make([]any, 0, len(descs))
	for _, d := range descs {
		props := map[string]any{
			"type":   map[string]any{"const": d.Type},
			"config": pluginConfigSchema(reg, d, defs.PluginBlock(d.Kind, d.Type)),
		}
		for name, prop := range baseProps {
			if name == "type" || name == "config" {
				continue
			}
			props[name] = prop
		}
		altRequired := required
		block, _ := configuration.ObjectOf(defs.PluginBlock(d.Kind, d.Type))
		if len(block) == 0 {
			// The config key is the one field a plugin block creates whole: with
			// no block at all, the strict decoder demands it like any other.
			altRequired = append(append([]string{}, required...), "config")
		}
		alternatives = append(alternatives, map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties":           props,
			"required":             altRequired,
		})
	}
	return map[string]any{"oneOf": alternatives}
}

func pluginConfigSchema(reg *instances.Registry, d instances.Descriptor, block jsontext.Value) map[string]any {
	t, ok := reg.ConfigType(d.Kind, d.Type)
	if !ok {
		return map[string]any{}
	}
	return configTypeSchema(t, block, false)
}

func configTypeSchema(t reflect.Type, block jsontext.Value, partial bool) map[string]any {
	t = deref(t)
	if t.Kind() != reflect.Struct || len(fieldsOf(t)) == 0 {
		if partial && t.Kind() != reflect.Struct {
			return schemaForKind(t, block, true)
		}
		return map[string]any{}
	}
	return typeObject(t, block, partial)
}

func secretSchema(partial bool) map[string]any {
	s := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"file": map[string]any{"type": "string", "description": "path of a mounted secret file"},
		},
		"x-secret": true,
	}
	if !partial {
		s["required"] = []string{"file"}
	}
	return s
}

// typeObject renders one Go struct type as a JSON Schema object exactly the way
// the strict decoder reads it after the merge: every exported member with a
// JSON name is required when the deployment states it (unless partial is true),
// carries `default` when the defaults document fills it, and the whole object
// is refused for unknown members. In partial mode, slice-of-struct fields with
// exported fields also emit a `name[]` property matching configuration/shape.go.
func typeObject(t reflect.Type, block jsontext.Value, partial bool) map[string]any {
	t = deref(t)
	obj, _ := configuration.ObjectOf(block)
	props := map[string]any{}
	required := []string{}
	if t.Kind() == reflect.Struct {
		for i := range t.NumField() {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if !f.IsExported() || name == "" || name == "-" {
				continue
			}
			val, has := obj[name]
			props[name] = schemaForType(f.Type, f.Tag.Get("doc"), val, partial)
			if partial {
				ft := deref(f.Type)
				if ft.Kind() == reflect.Slice {
					if elem := deref(ft.Elem()); elem.Kind() == reflect.Struct && len(fieldsOf(elem)) > 0 {
						props[name+"[]"] = schemaForType(elem, "", obj[name+"[]"], true)
					}
				}
			}
			if has {
				if len(fieldsOf(f.Type)) == 0 {
					s, _ := props[name].(map[string]any)
					s["default"] = jsontext.Value(val).Clone()
				}
				if deref(f.Type) == reflect.TypeFor[jsontext.Value]() {
					// Opaque bytes another layer decodes; the document fills them.
					continue
				}
			}
			if !partial && configuration.RequiredField(f) {
				required = append(required, name)
			}
		}
	}
	return map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           props,
		"required":             required,
	}
}

// schemaForType is typeObject's per-field half: the single reflection path for
// configuration sections, factory configs, and provider configs.
func schemaForType(t reflect.Type, doc string, block jsontext.Value, partial bool) map[string]any {
	s := schemaForKind(t, block, partial)
	if doc != "" {
		s["description"] = doc
	}
	if configuration.IsSecretType(t) {
		s["x-secret"] = true
	}
	return s
}

func schemaForKind(t reflect.Type, block jsontext.Value, partial bool) map[string]any {
	t = deref(t)
	switch t {
	case reflect.TypeFor[model.Duration]():
		return map[string]any{"type": "string", "description": "a duration string, e.g. \"30s\""}
	case reflect.TypeFor[model.ByteSize]():
		return map[string]any{"type": []string{"integer", "string"},
			"description": "a whole number of bytes, or digits with a unit: KB, MB, GB, TB (1000^n) or KiB, MiB, GiB, TiB (1024^n)"}
	case reflect.TypeFor[configuration.Template]():
		return map[string]any{"type": "string"}
	case reflect.TypeFor[configuration.Secret]():
		return secretSchema(partial)
	case reflect.TypeFor[jsontext.Value]():
		return map[string]any{}
	case reflect.TypeFor[pluginerrors.Class]():
		return map[string]any{"type": "string", "enum": []string{string(pluginerrors.ClassTransient), string(pluginerrors.ClassPermanent)}}
	case reflect.TypeFor[model.Importance]():
		return map[string]any{"type": "string", "enum": []string{string(model.ImportanceRequired), string(model.ImportanceBestEffort)}}
	case reflect.TypeFor[model.Sensitivity]():
		return map[string]any{"type": "string", "enum": []string{string(model.SensitivityPlain), string(model.SensitivitySecret)}}
	}
	switch t.Kind() {
	case reflect.String:
		return map[string]any{"type": "string"}
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}
	case reflect.Slice, reflect.Array:
		return map[string]any{"type": "array", "items": schemaForKind(t.Elem(), nil, partial)}
	case reflect.Map:
		return map[string]any{"type": "object", "additionalProperties": schemaForKind(t.Elem(), nil, partial)}
	case reflect.Struct:
		return typeObject(t, block, partial)
	default:
		return map[string]any{}
	}
}

// fieldsOf returns the exported fields of a struct type, or nil for anything
// else — what tells a leaf from a structure.
func fieldsOf(t reflect.Type) []reflect.StructField {
	t = deref(t)
	if t.Kind() != reflect.Struct {
		return nil
	}
	out := make([]reflect.StructField, 0, t.NumField())
	for i := range t.NumField() {
		if f := t.Field(i); f.IsExported() {
			out = append(out, f)
		}
	}
	return out
}

func deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}
