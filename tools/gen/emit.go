package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/format"
	"path/filepath"
	"sort"
	"strings"

	"github.com/vi-latyshev/go-cluster-backup/tools/internal/pluginmeta"
)

// marshalIndent and formatSource are the unprovokable failure seams: encoding
// a fixed struct of strings and formatting generated Go cannot fail in normal
// use, so tests override them to prove the error paths.
var (
	marshalIndent = json.MarshalIndent
	formatSource  = format.Source
)

// entry pairs a discovered plugin with its generated import alias.
type entry struct {
	*plugin
	alias string
	ident string
}

// importSpec is one import entry in a generated file.
type importSpec struct {
	alias string
	path  string
}

// output is one tracked generated file.
type output struct {
	path string
	data []byte
}

// render discovers the plugins of the module at root and returns the tracked
// files: the composition root, its hostless half and the Floor manifest.
func render(root string) ([]output, error) {
	tree, err := pluginmeta.Read(root)
	if err != nil {
		return nil, err
	}
	module := tree.Module
	plugins, err := loadTree(tree)
	if err != nil {
		return nil, err
	}
	closure, err := floorClosure(plugins)
	if err != nil {
		return nil, err
	}
	code, err := renderAll(module, plugins)
	if err != nil {
		return nil, err
	}
	components, err := renderComponents(module, plugins)
	if err != nil {
		return nil, err
	}
	manifest, err := renderFloor(plugins, closure)
	if err != nil {
		return nil, err
	}
	return []output{
		{path: filepath.Join(root, filepath.FromSlash(allPath), generatedName), data: code},
		{path: filepath.Join(root, filepath.FromSlash(componentsPath), generatedName), data: components},
		{path: filepath.Join(root, filepath.FromSlash(allPath), floorName), data: manifest},
	}, nil
}

// floorClosure computes the effective floor set the manifest records: every
// plugin whose Spec declares Floor plus, transitively, every effective
// dependency of one. Declared-Floor and promoted dependencies are
// indistinguishable — both are mandatory. The dependency graph is the generated
// production imports united with the literal Spec.Requires; every edge must name
// a compiled plugin, and a cycle or a self-dependency is refused.
func floorClosure(plugins []*plugin) (map[string]bool, error) {
	byID := make(map[string]*plugin, len(plugins))
	for _, p := range plugins {
		byID[p.id] = p
	}
	deps := make(map[string][]string, len(plugins))
	for _, p := range plugins {
		effective := effectiveDependencies(p)
		for _, dep := range effective {
			switch {
			case dep == p.id:
				return nil, fmt.Errorf("plugin %q depends on itself", p.id)
			case byID[dep] == nil:
				return nil, fmt.Errorf("plugin %q depends on unregistered plugin %q", p.id, dep)
			}
		}
		deps[p.id] = effective
	}
	if err := checkCycles(plugins, deps); err != nil {
		return nil, err
	}
	set := make(map[string]bool, len(plugins))
	queue := make([]string, 0, len(plugins))
	for _, p := range plugins {
		if p.floor {
			queue = append(queue, p.id)
		}
	}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		if set[id] {
			continue
		}
		set[id] = true
		queue = append(queue, deps[id]...)
	}
	return set, nil
}

// effectiveDependencies is the generated imports united with the runtime-only
// Requires, imports first, without duplicates — the order the loader uses.
func effectiveDependencies(p *plugin) []string {
	seen := make(map[string]bool, len(p.imports)+len(p.requires))
	out := make([]string, 0, len(p.imports)+len(p.requires))
	for _, dep := range append(append([]string(nil), p.imports...), p.requires...) {
		if seen[dep] {
			continue
		}
		seen[dep] = true
		out = append(out, dep)
	}
	return out
}

// checkCycles refuses a dependency cycle, naming the path that closes it.
func checkCycles(plugins []*plugin, deps map[string][]string) error {
	const (
		unvisited = iota
		visiting
		visited
	)
	color := make(map[string]int, len(plugins))
	var visit func(id string, path []string) error
	visit = func(id string, path []string) error {
		switch color[id] {
		case visiting:
			return fmt.Errorf("dependency cycle: %s", strings.Join(append(path, id), " -> "))
		case visited:
			return nil
		}
		color[id] = visiting
		for _, dep := range deps[id] {
			if err := visit(dep, append(append([]string(nil), path...), id)); err != nil {
				return err
			}
		}
		color[id] = visited
		return nil
	}
	for _, p := range plugins {
		if err := visit(p.id, nil); err != nil {
			return err
		}
	}
	return nil
}

var reservedIdents = map[string]bool{"loader": true, "instances": true, "components": true}

// renderAll writes the composition root: Register over a fresh factory registry
// and Compose over a caller's, both the hostless half plus every process host.
func renderAll(module string, plugins []*plugin) ([]byte, error) {
	ordered := sortPlugins(plugins)
	var hosts []entry
	for _, p := range ordered {
		if pluginmeta.IsHostDir(p.dir) {
			hosts = append(hosts, entry{plugin: p})
		}
	}
	assignAliases(hosts, reservedIdents)
	componentsImport := module + "/" + componentsPath

	var b bytes.Buffer
	b.WriteString("// Code generated by tools/gen; DO NOT EDIT.\n\n")
	b.WriteString("// Package all is the compiled distribution's composition root: one Register\n")
	b.WriteString("// call installs every plugin of this repository over a fresh factory registry,\n")
	b.WriteString("// and one Compose call installs them over a registry the caller owns. It is not\n")
	b.WriteString("// a plugin itself.\n")
	b.WriteString("package all\n\n")
	imports := []importSpec{
		{path: module + "/internal/loader"},
		{path: module + "/internal/plugins/instances"},
		{path: componentsImport},
	}
	for _, p := range hosts {
		imports = append(imports, importSpec{alias: p.alias, path: p.path})
	}
	writeImports(&b, imports)
	b.WriteString("// Register installs every compiled plugin — the process hosts included — over\n")
	b.WriteString("// one fresh factory registry.\n")
	b.WriteString("func Register(r *loader.Registry) error {\n")
	b.WriteString("\treturn Compose(r, instances.NewRegistry())\n")
	b.WriteString("}\n\n")
	b.WriteString("// Compose installs every compiled plugin over a factory registry the caller\n")
	b.WriteString("// owns: the hostless half first, then each host's Apply.\n")
	b.WriteString("func Compose(r *loader.Registry, factories *instances.Registry) error {\n")
	b.WriteString("\tif err := components.Compose(r, factories); err != nil {\n")
	b.WriteString("\t\treturn err\n")
	b.WriteString("\t}\n")
	writeAdds(&b, hosts)
	b.WriteString("\treturn nil\n}\n")
	return formatSource(b.Bytes())
}

// renderComponents writes the hostless half: every compiled plugin except the
// process hosts, over one Compose call. It imports no host, so a host's own
// white-box tests can build the graph without an import cycle.
func renderComponents(module string, plugins []*plugin) ([]byte, error) {
	ordered := sortPlugins(plugins)
	components := make([]entry, 0, len(ordered))
	for _, p := range ordered {
		if !pluginmeta.IsHostDir(p.dir) {
			components = append(components, entry{plugin: p})
		}
	}
	instancesImport := module + "/internal/plugins/instances"
	// The registry package is a library plugin like any other; this file already
	// imports it, so its own entry stays unaliased while every other package
	// named "instances" receives a deterministic alias.
	named := make([]*entry, 0, len(components))
	for i := range components {
		e := &components[i]
		if !importableFrom(module+"/"+componentsPath, e.path) {
			return nil, fmt.Errorf("plugin %s is inside a Go internal boundary", e.path)
		}
		if e.path == instancesImport {
			e.ident = e.name
			continue
		}
		named = append(named, e)
	}
	assignAliasesPtr(named, reservedIdents)

	var b bytes.Buffer
	b.WriteString("// Code generated by tools/gen; DO NOT EDIT.\n\n")
	b.WriteString("// Package components is the compiled distribution without its process hosts:\n")
	b.WriteString("// every provider, workflow and library plugin in one Compose call. It imports\n")
	b.WriteString("// no host, so a host's own white-box tests build this half and add the host\n")
	b.WriteString("// themselves.\n")
	b.WriteString("package components\n\n")
	imports := []importSpec{
		{path: module + "/internal/loader"},
		{path: instancesImport},
	}
	for _, p := range components {
		imports = append(imports, importSpec{alias: p.alias, path: p.path})
	}
	writeImports(&b, imports)
	b.WriteString("// Compose installs every compiled non-host plugin: the generated import graph,\n")
	b.WriteString("// then one loader.Add per plugin. A factory backend also contributes to\n")
	b.WriteString("// factories.\n")
	b.WriteString("func Compose(r *loader.Registry, factories *instances.Registry) error {\n")
	renderImports(&b, ordered)
	writeAdds(&b, components)
	b.WriteString("\treturn nil\n}\n")
	return formatSource(b.Bytes())
}

// sortPlugins orders the plugin set by import path, the stable order every
// generated file lists.
func sortPlugins(plugins []*plugin) []*plugin {
	ordered := append([]*plugin(nil), plugins...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].path < ordered[j].path })
	return ordered
}

// assignAliases assigns deterministic import aliases to a slice of entries.
func assignAliases(entries []entry, reserved map[string]bool) {
	ptrs := make([]*entry, len(entries))
	for i := range entries {
		ptrs[i] = &entries[i]
	}
	assignAliasesPtr(ptrs, reserved)
}

// assignAliasesPtr keeps unique, non-reserved package names unaliased and
// assigns deterministic path-derived aliases (with _2, _3, ... suffixes on
// collision) to duplicate or reserved names.
func assignAliasesPtr(entries []*entry, reserved map[string]bool) {
	counts := make(map[string]int, len(entries))
	for _, e := range entries {
		counts[e.name]++
	}
	used := make(map[string]bool, len(reserved)+len(entries))
	for name := range reserved {
		used[name] = true
	}
	for _, e := range entries {
		if counts[e.name] == 1 && !reserved[e.name] {
			e.alias = ""
			e.ident = e.name
			used[e.name] = true
		}
	}
	replacer := strings.NewReplacer("/", "_", "-", "_")
	for _, e := range entries {
		if e.ident != "" {
			continue
		}
		base := replacer.Replace(strings.TrimPrefix(e.dir, pluginsPrefix))
		alias := base
		for n := 2; used[alias]; n++ {
			alias = fmt.Sprintf("%s_%d", base, n)
		}
		used[alias] = true
		e.alias = alias
		e.ident = alias
	}
}

// writeImports writes a sorted, deduplicated import block.
func writeImports(b *bytes.Buffer, imports []importSpec) {
	seen := make(map[string]bool, len(imports))
	sorted := make([]importSpec, 0, len(imports))
	for _, imp := range imports {
		if seen[imp.path] {
			continue
		}
		seen[imp.path] = true
		sorted = append(sorted, imp)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].path < sorted[j].path })
	b.WriteString("import (\n")
	for _, imp := range sorted {
		if imp.alias != "" {
			fmt.Fprintf(b, "\t%s %q\n", imp.alias, imp.path)
		} else {
			fmt.Fprintf(b, "\t%q\n", imp.path)
		}
	}
	b.WriteString(")\n\n")
}

// writeAdds writes the one registration table and its loop.
func writeAdds(b *bytes.Buffer, plugins []entry) {
	b.WriteString("\tadds := []struct {\n")
	b.WriteString("\t\tspec  loader.Spec\n")
	b.WriteString("\t\tapply func(*loader.Registry) error\n")
	b.WriteString("\t}{\n")
	for _, p := range plugins {
		switch p.apply {
		case applyNone:
			fmt.Fprintf(b, "\t\t{%s.Spec, nil},\n", p.ident)
		case applyFactory:
			fmt.Fprintf(b, "\t\t{%s.Spec, func(lr *loader.Registry) error { return %s.Apply(lr, factories) }},\n", p.ident, p.ident)
		default:
			fmt.Fprintf(b, "\t\t{%s.Spec, %s.Apply},\n", p.ident, p.ident)
		}
	}
	b.WriteString("\t}\n")
	b.WriteString("\tfor _, add := range adds {\n")
	b.WriteString("\t\tif err := loader.Add(r, add.spec, add.apply); err != nil {\n")
	b.WriteString("\t\t\treturn err\n")
	b.WriteString("\t\t}\n")
	b.WriteString("\t}\n")
}

// importableFrom reports whether the Go internal rule lets importer import
// target: every "internal" path element allows only packages rooted at its
// parent directory. The topology is legal when the composition root sits under
// each boundary.
func importableFrom(importer, target string) bool {
	elements := strings.Split(target, "/")
	for i, element := range elements {
		if i == 0 || element != "internal" {
			continue
		}
		boundary := strings.Join(elements[:i], "/")
		if importer != boundary && !strings.HasPrefix(importer, boundary+"/") {
			return false
		}
	}
	return true
}

// renderImports writes the generated import graph. An empty graph is a valid
// distribution of plugins that import no other plugin.
func renderImports(b *bytes.Buffer, plugins []*plugin) {
	deps := make([]*plugin, 0, len(plugins))
	for _, p := range plugins {
		if len(p.imports) > 0 {
			deps = append(deps, p)
		}
	}
	if len(deps) == 0 {
		b.WriteString("\tif err := loader.SetImports(r, loader.Imports{}); err != nil {\n\t\treturn err\n\t}\n")
		return
	}
	width := 0
	keys := make([]string, len(deps))
	for i, p := range deps {
		keys[i] = fmt.Sprintf("%q:", p.id)
		width = max(width, len(keys[i]))
	}
	b.WriteString("\tif err := loader.SetImports(r, loader.Imports{\n")
	for i, p := range deps {
		fmt.Fprintf(b, "\t\t%s%s {", keys[i], strings.Repeat(" ", width-len(keys[i])))
		for j, dep := range p.imports {
			if j > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(b, "%q", dep)
		}
		b.WriteString("},\n")
	}
	b.WriteString("\t}); err != nil {\n\t\treturn err\n\t}\n")
}

// floorPlugin is one manifest row: the compiled identity and dependency facts a
// reviewer or a rule can check without decoding the generated Go.
type floorPlugin struct {
	ID       string   `json:"id"`
	Factory  bool     `json:"factory"`
	Floor    bool     `json:"floor"`
	Imports  []string `json:"imports,omitempty"`
	Requires []string `json:"requires,omitempty"`
	After    []string `json:"after,omitempty"`
}

// renderFloor writes the tracked manifest, one row per plugin sorted by id and
// the effective floor set the closure computed.
func renderFloor(plugins []*plugin, closure map[string]bool) ([]byte, error) {
	rows := make([]floorPlugin, 0, len(plugins))
	for _, p := range plugins {
		rows = append(rows, floorPlugin{
			ID:       p.id,
			Factory:  p.factory,
			Floor:    closure[p.id],
			Imports:  p.imports,
			Requires: p.requires,
			After:    p.after,
		})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	data, err := marshalIndent(struct {
		Plugins []floorPlugin `json:"plugins"`
	}{Plugins: rows}, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode floor manifest: %w", err)
	}
	return append(data, '\n'), nil
}
