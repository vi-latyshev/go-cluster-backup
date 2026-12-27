package configuration

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"text/template"

	"encoding/json/jsontext"
	json "encoding/json/v2"
)

// optionalTag marks a configuration section that may be absent from a given config
// file (a run-shaped file has no `stage`, a stage-shaped one no `storages`),
// and which a
// defaults document therefore never creates: the section is the deployment's to
// declare. Plugin configs never use it.
const optionalTag = "optional"

// requiredTag marks a config field the deployment states itself, because no one value
// suits every deployment or a wrong silent one would lose data. A field
// carrying it may never appear in a defaults document — the check at startup
// refuses that by name. Every config field is either required or present in a
// defaults document; the check proves that too, field by field.
const requiredTag = "required"

// RequiredField reports whether one struct field must be stated by the deployment: it
// carries required:"true", or its type is a secret reference — a document never
// supplies a credential, and a default for one would be a literal where a
// mounted file belongs. The value is read as exactly "true"; any other value is
// not required, which leaves the field to the completeness rule.
func RequiredField(f reflect.StructField) bool {
	return f.Tag.Get(requiredTag) == "true" || IsSecretType(f.Type)
}

// OptionalField reports whether one struct field is a configuration section a given
// config file may leave out (a run-shaped file has no `stage`). A defaults
// document
// never creates one: the section is the deployment's to declare, and the document
// only fills it once it is there.
func OptionalField(f reflect.StructField) bool { return f.Tag.Get(optionalTag) != "" }

// Decode strictly decodes raw config bytes into cfg (a pointer to a struct):
// every field must be present — the walk is recursive and reports each gap with
// its JSON-pointer path — unknown members are rejected, a Validator runs when
// decoding was clean, and every Template field is parsed with the core function
// set plus, when cfg implements TemplateFuncs, the functions that adds.
// All errors are collected, not just the first.
func Decode(raw jsontext.Value, cfg any) error {
	rv := reflect.ValueOf(cfg)
	t := rv.Type()
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	var errs []error
	missErrs, nullErrs := walkPresence(t, raw, "")
	errs = append(errs, missErrs...)
	errs = append(errs, nullErrs...)
	err := json.Unmarshal(raw, cfg, json.RejectUnknownMembers(true))
	if err != nil {
		errs = append(errs, err)
	}
	funcs, ferr := funcsFor(cfg)
	if ferr != nil {
		errs = append(errs, ferr)
	}
	if err == nil {
		errs = append(errs, parseTemplates(rv.Elem(), funcs, "")...)
	}
	if len(errs) == 0 {
		if v, ok := cfg.(Validator); ok {
			errs = append(errs, v.Validate())
		}
	}
	return errors.Join(errs...)
}

// AbsolutePath validates a config field that names a path: it must be present
// and absolute, because a plugin that runs in a container has no useful
// working directory. The returned errors are what a Validate aggregates; field
// is the JSON path for the message.
func AbsolutePath(path, field string) []error {
	if path == "" {
		return []error{fmt.Errorf("%s is empty", field)}
	}
	if !filepath.IsAbs(path) {
		return []error{fmt.Errorf("%s %q must be absolute", field, path)}
	}
	return nil
}

// DecodeOptions strictly decodes one instance's option block — the JSON bytes
// a kind hands an instance itself, restore.apply.<type> being the one shipped:
// an absent value is an error (options are never defaulted, nothing
// destructive ever happens by omission) and a bad member is refused with the
// block's name. key names the config location in both messages.
func DecodeOptions[T any](raw jsontext.Value, key string) (T, error) {
	var opts T
	if len(raw) == 0 {
		return opts, fmt.Errorf("%s is not configured; there is nothing to decode", key)
	}
	if err := Decode(raw, &opts); err != nil {
		return opts, fmt.Errorf("%s: %w", key, err)
	}
	return opts, nil
}

// TemplateFuncs is implemented by a config whose Template fields need functions
// beyond CoreFuncs; the returned map is merged in at decode time.
type TemplateFuncs interface{ TemplateFuncs() template.FuncMap }

func funcsFor(cfg any) (template.FuncMap, error) {
	funcs := CoreFuncs()
	tf, ok := cfg.(TemplateFuncs)
	if !ok {
		return funcs, nil
	}
	var errs []error
	extra := tf.TemplateFuncs()
	for _, name := range sortedKeys(extra) {
		if _, dup := funcs[name]; dup {
			errs = append(errs, fmt.Errorf("template function %q already exists in the core set", name))
			continue
		}
		funcs[name] = extra[name]
	}
	return funcs, errors.Join(errs...)
}

// walkPresence reports every missing required struct field and every JSON null
// the config carries, recursively, with its RFC 6901 pointer. Checking null
// first avoids cascading missing-field errors under a null container. Opaque
// byte fields (jsontext.Value) are leaves here; CheckNulls walks opaque configs.
func walkPresence(t reflect.Type, raw jsontext.Value, path string) (missErrs, nullErrs []error) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if IsNull(raw) {
		return nil, []error{nullError(path)}
	}
	switch t.Kind() {
	case reflect.Struct:
		var obj map[string]jsontext.Value
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, nil // wrong shape: the strict decode reports it
		}
		for i := range t.NumField() {
			f := t.Field(i)
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if !f.IsExported() || name == "" || name == "-" {
				continue
			}
			val, ok := obj[name]
			if !ok {
				if OptionalField(f) {
					continue
				}
				missErrs = append(missErrs, fmt.Errorf("missing field %s", AppendPointer(path, name)))
				continue
			}
			m, n := walkPresence(f.Type, val, AppendPointer(path, name))
			missErrs = append(missErrs, m...)
			nullErrs = append(nullErrs, n...)
		}
		return missErrs, nullErrs
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return nil, nil // raw bytes
		}
		var items []jsontext.Value
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, nil
		}
		for i, item := range items {
			m, n := walkPresence(t.Elem(), item, AppendPointer(path, strconv.Itoa(i)))
			missErrs = append(missErrs, m...)
			nullErrs = append(nullErrs, n...)
		}
		return missErrs, nullErrs
	case reflect.Map:
		var obj map[string]jsontext.Value
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, nil
		}
		for _, k := range sortedKeys(obj) {
			m, n := walkPresence(t.Elem(), obj[k], AppendPointer(path, k))
			missErrs = append(missErrs, m...)
			nullErrs = append(nullErrs, n...)
		}
		return missErrs, nullErrs
	}
	return nil, nil
}

// nullError is the one wording a null is reported with, wherever it is found.
func nullError(path string) error {
	return fmt.Errorf("%s is null; a member that is present carries a value, and a section that is out is written by removing it", path)
}

// ObjectOf reads one raw JSON value as an object: what a defaults block is,
// and what every walk over one looks a field up in. It answers false for a
// value that is not an object, or does not parse.
func ObjectOf(raw jsontext.Value) (map[string]jsontext.Value, bool) {
	var obj map[string]jsontext.Value
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, false
	}
	return obj, true
}

// IsNull reports whether a raw JSON value is a null, whitespace included. The
// defaults mechanism refuses one in both layers: the document and the user's file.
func IsNull(raw jsontext.Value) bool { return bytes.Equal(bytes.TrimSpace(raw), []byte("null")) }

var templateType = reflect.TypeFor[Template]()

// parseTemplates finalizes every Template reachable from v, reporting parse errors
// with the field's path.
func parseTemplates(v reflect.Value, funcs template.FuncMap, path string) []error {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return parseTemplates(v.Elem(), funcs, path)
	case reflect.Struct:
		if v.Type() == templateType {
			if !v.CanAddr() {
				return nil
			}
			if err := v.Addr().Interface().(*Template).finalize(path, funcs); err != nil {
				return []error{err}
			}
			return nil
		}
		var errs []error
		t := v.Type()
		for i := range t.NumField() {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "" || name == "-" {
				name = f.Name
			}
			errs = append(errs, parseTemplates(v.Field(i), funcs, AppendPointer(path, name))...)
		}
		return errs
	case reflect.Slice, reflect.Array:
		var errs []error
		for i := range v.Len() {
			errs = append(errs, parseTemplates(v.Index(i), funcs, AppendPointer(path, strconv.Itoa(i)))...)
		}
		return errs
	case reflect.Map:
		var errs []error
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int {
			return cmp.Compare(fmt.Sprint(a.Interface()), fmt.Sprint(b.Interface()))
		})
		for _, k := range keys {
			// map values are not addressable: finalize a copy and store it back.
			nv := reflect.New(v.Type().Elem()).Elem()
			nv.Set(v.MapIndex(k))
			es := parseTemplates(nv, funcs, AppendPointer(path, fmt.Sprint(k.Interface())))
			errs = append(errs, es...)
			if len(es) == 0 {
				v.SetMapIndex(k, nv)
			}
		}
		return errs
	}
	return nil
}

// IsSecretType reports whether a field type is the Secret reference — pointer
// and slice wrapping included; a descriptor marks such a field Secret.
func IsSecretType(t reflect.Type) bool {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		t = t.Elem()
	}
	return t == reflect.TypeFor[Secret]()
}
