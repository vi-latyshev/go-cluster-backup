package kuberneteslabels

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"text/template"

	"encoding/json/jsontext"
	json "encoding/json/v2"

	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/configuration"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/errors"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/kubeapi"
	"github.com/vi-latyshev/go-cluster-backup/internal/plugins/must"
)

// state is the render context shared by every template of one config instance.
// configuration.Decode parses a Template field at decode time with the functions
// TemplateFuncs returns, and the decoded config is copied afterwards — so the
// functions reach the object they resolve against through this shared pointer,
// which TemplateFuncs allocates and New fills in.
type state struct {
	secretsDir string
	pageSize   int
	exclude    ExcludeConfig
	lazy       *kubeapi.Lazy
	rules      []preparedRule
	log        *slog.Logger
	// nodeEnv, nodeScope and writerNodes are the node settings of this
	// instance: the environment that names this pod's node, whether the proof
	// scopes the discovery, and the declared set of writer nodes.
	nodeEnv        string
	nodeScope      bool
	writerNodes    []string
	secretSubdirMu sync.Mutex
	secretSubdir   string
	run            *collectRun
}

// collectRun holds every piece of mutable state scoped to one Check or
// Discover call. Creating a fresh value at entry and clearing it on return
// ensures retries see current cluster state and nothing leaks between calls.
type collectRun struct {
	ctx    context.Context
	client *kubeapi.Client
	object *object
	node   nodeState
	nodes  map[string]nodeResult
	// acct is the collect's own accounting while the claim rules run: the
	// mounting pods an unpinned hostPath volume takes its node from.
	acct *accounting
	// placements is the node verdict claimPlacement reached for each claim of
	// this collect, by namespace/name: volumePath answers from it, so the
	// template and the claim's own verdict can never disagree.
	placements map[string]placement
	// volumes is each PersistentVolume as volumePath reads it, by name: the
	// node path its data lives at ("") when it has none, the claim it is
	// bound to, and the node affinity that says where the data is. Read once
	// per collect by volumePath. volumeListed says whether that read was
	// attempted and volumeErr what it answered: one attempt per plugin call,
	// so the objects after a failure share the error and its class instead of
	// hammering the API.
	volumes      map[string]volume
	volumeListed bool
	volumeErr    error
	secrets      map[string]secretResult
	configMaps   map[string]configMapResult
}

type secretResult struct {
	secret kubeapi.Secret
	err    error
}

type configMapResult struct {
	cm  kubeapi.ConfigMap
	err error
}

// volume is one PersistentVolume as volumePath reads it: where its data lives
// on a node, the claim it is bound to, and the required node affinity that
// pins it to a node. A volume bound to another claim — including another
// incarnation of a claim of the same name — is never this claim's volume,
// however stale spec.volumeName is.
type volume struct {
	path           string
	local          bool
	claimNamespace string
	claimName      string
	claimUID       string
	// pinned is true when the volume carries a required node affinity with
	// terms; affinity is those terms, ORed the way the API reads them.
	pinned   bool
	affinity []kubeapi.NodeSelectorTerm
}

// preparedRule is a validated rule with its source config parsed into the
// template tree that renders per object.
type preparedRule struct {
	rule   rule
	source *node
}

func (c *Config) stateOrNew() *state {
	if c.state == nil {
		c.state = &state{}
	}
	return c.state
}

// TemplateFuncs adds the rule functions to every template of this config:
//
//	label      NAME                   -> the object's label NAME
//	envValue   CONTAINER VAR          -> the resolved environment variable
//	envFile    CONTAINER VAR          -> path of a 0600 file holding it
//	port       CONTAINER PORT         -> the declared containerPort
//	volumePath                        -> the node path of the claim's volume
//
// volumePath is the one function a claim rule needs: it answers where the
// claim's data lives on the node, so a file-tree source reads the volume itself
// and not a mount made for this pod. The PersistentVolumes are listed once per
// discovery, and a listing that fails is a problem of the objects that asked
// for a path — never of the discovery, whose other rules must still run.
//
// CONTAINER and PORT are explicit indices into the pod spec, so the positional
// convention of a rule is in its config, not here. The environment forms are
// the ones a pod may use: a literal value, secretKeyRef and configMapKeyRef;
// fieldRef, resourceFieldRef and envFrom are refused with an error naming the
// object and the variable. A missing container, variable or port is an error
// too. A value resolved for envFile is written under secrets_dir and never
// appears in a rendered config, a log line or an error.
func (c *Config) TemplateFuncs() template.FuncMap { return c.stateOrNew().funcs() }

func (s *state) funcs() template.FuncMap {
	return template.FuncMap{
		"label":      s.fnLabel,
		"envValue":   s.fnEnvValue,
		"envFile":    s.fnEnvFile,
		"port":       s.fnPort,
		"volumePath": s.fnVolumePath,
	}
}

// object is one listed resource as the templates see it.
type object struct {
	resource   string // "pod" or "persistentvolumeclaim", for error messages
	namespace  string
	name       string
	uid        string
	labels     map[string]string
	phase      string
	containers []kubeapi.Container
	// claims is a pod's own list: the claims its volumes mount, which its dump
	// covers or its marker excludes.
	claims []string
	// nodeName is the node a pod is scheduled on: the proof of whose data it
	// is, and of where an unpinned hostPath claim lives.
	nodeName string
	// volumeName is a claim's binding: the PersistentVolume its data lives on.
	volumeName string
}

func (o object) id() string { return fmt.Sprintf("%s %s/%s", o.resource, o.namespace, o.name) }

// objectData is the dot of every template: the matched object's identity.
type objectData struct {
	Namespace string
	Name      string
	Labels    map[string]string
	Phase     string
}

func (o object) data() objectData {
	return objectData{Namespace: o.namespace, Name: o.name, Labels: o.labels, Phase: o.phase}
}

func (s *state) current() (object, error) {
	if s.run == nil || s.run.object == nil {
		return object{}, errors.New("no object is bound to this render")
	}
	return *s.run.object, nil
}

func (s *state) fnLabel(name string) (string, error) {
	o, err := s.current()
	if err != nil {
		return "", err
	}
	value, ok := o.labels[name]
	if !ok {
		return "", fmt.Errorf("%s has no label %q", o.id(), name)
	}
	return value, nil
}

func (s *state) fnEnvValue(container int, name string) (string, error) {
	resolved, err := s.resolveEnv(container, name)
	if err != nil {
		return "", err
	}
	return resolved.value, nil
}

func (s *state) fnEnvFile(container int, name string) (string, error) {
	resolved, err := s.resolveEnv(container, name)
	if err != nil {
		return "", err
	}
	return s.writeSecretFile(resolved)
}

func (s *state) fnPort(container, port int) (string, error) {
	o, err := s.current()
	if err != nil {
		return "", err
	}
	if o.resource != "pod" {
		return "", fmt.Errorf("%s declares no containers, so it declares no ports", o.id())
	}
	if container < 0 || container >= len(o.containers) {
		return "", fmt.Errorf("%s has no container %d (it has %d)", o.id(), container, len(o.containers))
	}
	ports := o.containers[container].Ports
	if port < 0 || port >= len(ports) {
		return "", fmt.Errorf("%s container %d (%s) has no port %d (it has %d)", o.id(), container, o.containers[container].Name, port, len(ports))
	}
	return strconv.Itoa(ports[port].ContainerPort), nil
}

// fnVolumePath answers the path the object's volume lives at on the node: for a
// claim, the directory the PersistentVolume it is bound to stores data in, once
// the volume is proven to be this writer's node's own. Every node check — a
// Bound claim decided by claimFound, a claim a rule in another phase renders —
// goes through the one placement resolver, so no phase and no rule can read a
// path the placement never proved. Every refusal names the object — a claim
// with no binding, a binding without a volume, a volume that is not node-local,
// a peer's volume — so the Problem lands on the artifact that asked and on no
// other.
func (s *state) fnVolumePath() (string, error) {
	o, err := s.current()
	if err != nil {
		return "", err
	}
	if o.resource != "persistentvolumeclaim" {
		return "", fmt.Errorf("%s declares no volume path; volumePath reads the volume a persistentvolumeclaim is bound to", o.id())
	}
	var p placement
	if s.nodeChecksOff() {
		v, err := s.claimVolume(o)
		if err != nil {
			return "", err
		}
		p.path = v.path
	} else {
		p, err = s.claimPlacement(o)
		if err != nil {
			return "", err
		}
	}
	if p.peer != "" {
		return "", pluginerrors.Permanent(fmt.Errorf("%s: its volume stores the data on node %q, a declared peer writer's node", o.id(), p.peer))
	}
	if p.path == "" {
		return "", pluginerrors.Permanent(fmt.Errorf("%s: persistentvolume %q holds no spec.local.path and no spec.hostPath.path, so it is not a volume on a node", o.id(), o.volumeName))
	}
	return p.path, nil
}

// claimVolume resolves the volume a claim is bound to and proves the binding:
// the claim names a volume, the cluster has it, and that volume is bound to
// this claim's own incarnation — never to a deleted claim of the same name. The
// path may be empty when the volume is not one on a node; the caller that needs
// a node path says so.
func (s *state) claimVolume(o object) (volume, error) {
	if o.volumeName == "" {
		return volume{}, fmt.Errorf("%s is bound to no volume (spec.volumeName is empty)", o.id())
	}
	paths, err := s.volumePaths()
	if err != nil {
		return volume{}, err
	}
	path, known := paths[o.volumeName]
	switch {
	case !known:
		return volume{}, pluginerrors.Permanent(fmt.Errorf("%s: the cluster has no persistentvolume named %q", o.id(), o.volumeName))
	case path.claimNamespace == "" && path.claimName == "":
		return volume{}, pluginerrors.Permanent(fmt.Errorf("%s: persistentvolume %q is bound to no claim, so it is not this claim's volume", o.id(), o.volumeName))
	case path.claimNamespace != o.namespace || path.claimName != o.name:
		return volume{}, pluginerrors.Permanent(fmt.Errorf("%s: persistentvolume %q is bound to claim %s/%s, not to this claim", o.id(), o.volumeName, path.claimNamespace, path.claimName))
	case path.claimUID == "" || path.claimUID != o.uid:
		return volume{}, pluginerrors.Permanent(fmt.Errorf("%s: persistentvolume %q is bound to claim %s/%s with uid %q, not to this claim (uid %q): the name was reused by another claim", o.id(), o.volumeName, path.claimNamespace, path.claimName, path.claimUID, o.uid))
	}
	return path, nil
}

// volumePaths lists the cluster's PersistentVolumes once per collect, mapping
// each name to the node path its data lives on — "" when it has none — and the
// claim it is bound to. A failed listing is cached with its class: the objects
// of this collect share the failure instead of each making the call execution
// counts as one attempt.
func (s *state) volumePaths() (map[string]volume, error) {
	if s.run.volumeListed {
		return s.run.volumes, s.run.volumeErr
	}
	s.run.volumeListed = true
	pvs, err := s.run.client.ListPVs(s.run.ctx, kubeapi.ListRequest{PageSize: s.pageSize})
	if err != nil {
		s.run.volumeErr = fmt.Errorf("reading the persistent volumes: %w", err)
		return nil, s.run.volumeErr
	}
	paths := make(map[string]volume, len(pvs))
	for _, pv := range pvs {
		var v volume
		if ref := pv.Spec.ClaimRef; ref != nil {
			v.claimNamespace, v.claimName, v.claimUID = ref.Namespace, ref.Name, ref.UID
		}
		switch {
		case pv.Spec.Local != nil:
			v.local = true
			v.path = pv.Spec.Local.Path
		case pv.Spec.HostPath != nil:
			v.path = pv.Spec.HostPath.Path
		}
		if required := pv.Spec.NodeAffinity; required != nil && required.Required != nil && len(required.Required.NodeSelectorTerms) > 0 {
			v.pinned = true
			v.affinity = required.Required.NodeSelectorTerms
		}
		paths[pv.Metadata.Name] = v
	}
	s.run.volumes = paths
	return paths, nil
}

// envValue is a resolved environment variable and where its file belongs.
type envValue struct {
	value     string
	namespace string
	// file is the path under secrets_dir/<namespace>: the referenced Secret or
	// ConfigMap key, or the literal's own slot.
	file string
}

func (s *state) resolveEnv(container int, name string) (envValue, error) {
	o, err := s.current()
	if err != nil {
		return envValue{}, err
	}
	if o.resource != "pod" {
		return envValue{}, fmt.Errorf("%s declares no containers, so envValue and envFile cannot read one", o.id())
	}
	if container < 0 || container >= len(o.containers) {
		return envValue{}, fmt.Errorf("%s has no container %d (it has %d)", o.id(), container, len(o.containers))
	}
	c := o.containers[container]
	for _, e := range c.Env {
		if e.Name == name {
			return s.fromEnvVar(o, container, e)
		}
	}
	message := fmt.Sprintf("%s container %d (%s) has no environment variable %q", o.id(), container, c.Name, name)
	if len(c.EnvFrom) > 0 {
		// envFrom imports a whole Secret or ConfigMap; the variable may exist
		// at run time and is still not readable here, so say so instead of
		// pretending the variable is absent.
		message += "; envFrom imports are not resolved"
	}
	return envValue{}, errors.New(message)
}

func (s *state) fromEnvVar(o object, container int, e kubeapi.EnvVar) (envValue, error) {
	if e.Value != nil {
		// An explicit literal, empty or not: the pod spec chose it, and no
		// reference is involved. The value belongs to ONE pod's spec, so the pod
		// is part of the slot: two pods of one namespace may state different
		// literals for the same variable, and a namespace-wide slot would let
		// the last render overwrite the first pod's file.
		return envValue{value: *e.Value, namespace: o.namespace, file: "literal/" + o.name + "/" + strconv.Itoa(container) + "-" + e.Name}, nil
	}
	keys := make([]string, 0, len(e.ValueFrom))
	for k := range e.ValueFrom {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) != 1 {
		return envValue{}, fmt.Errorf("%s container %d: environment variable %q has valueFrom sources %v, want exactly one", o.id(), container, e.Name, keys)
	}
	raw := e.ValueFrom[keys[0]]
	switch keys[0] {
	case "secretKeyRef":
		var ref kubeapi.KeySelector
		if err := json.Unmarshal(raw, &ref); err != nil {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q: %w", o.id(), container, e.Name, err)
		}
		if ref.Name == "" || ref.Key == "" {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q names an incomplete secretKeyRef", o.id(), container, e.Name)
		}
		secret, err := s.secret(o, container, e.Name, ref)
		if err != nil {
			return envValue{}, err
		}
		value, found, err := secret.Value(ref.Key)
		if err != nil {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q: %w", o.id(), container, e.Name, err)
		}
		if !found {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q: secret %s/%s has no key %q", o.id(), container, e.Name, o.namespace, ref.Name, ref.Key)
		}
		return envValue{value: value, namespace: o.namespace, file: "secret-" + ref.Name + "/" + ref.Key}, nil
	case "configMapKeyRef":
		var ref kubeapi.KeySelector
		if err := json.Unmarshal(raw, &ref); err != nil {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q: %w", o.id(), container, e.Name, err)
		}
		if ref.Name == "" || ref.Key == "" {
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q names an incomplete configMapKeyRef", o.id(), container, e.Name)
		}
		cm, err := s.configMap(o, container, e.Name, ref)
		if err != nil {
			return envValue{}, err
		}
		value, found := cm.Data[ref.Key]
		if !found {
			if _, binary := cm.BinaryData[ref.Key]; binary {
				return envValue{}, fmt.Errorf("%s container %d: environment variable %q: configmap %s/%s key %q holds binaryData, which is not supported", o.id(), container, e.Name, o.namespace, ref.Name, ref.Key)
			}
			return envValue{}, fmt.Errorf("%s container %d: environment variable %q: configmap %s/%s has no key %q", o.id(), container, e.Name, o.namespace, ref.Name, ref.Key)
		}
		return envValue{value: value, namespace: o.namespace, file: "configmap-" + ref.Name + "/" + ref.Key}, nil
	default:
		return envValue{}, fmt.Errorf("%s container %d: environment variable %q uses valueFrom.%s, which is not supported (supported: value, secretKeyRef, configMapKeyRef)", o.id(), container, e.Name, keys[0])
	}
}

// secret and configMap read one referenced object once per collect, cached by
// namespace/name; both name the object, the container and the variable in every
// error, so a refused read points at the rule that asked for it.
func (s *state) secret(o object, container int, variable string, ref kubeapi.KeySelector) (kubeapi.Secret, error) {
	key := o.namespace + "/" + ref.Name
	if s.run.secrets == nil {
		s.run.secrets = map[string]secretResult{}
	}
	r, ok := s.run.secrets[key]
	if !ok {
		r.secret, r.err = s.run.client.GetSecret(s.run.ctx, o.namespace, ref.Name)
		s.run.secrets[key] = r
	}
	if r.err != nil {
		return kubeapi.Secret{}, fmt.Errorf("%s container %d: environment variable %q: secret %s/%s: %w", o.id(), container, variable, o.namespace, ref.Name, r.err)
	}
	return r.secret, nil
}

func (s *state) configMap(o object, container int, variable string, ref kubeapi.KeySelector) (kubeapi.ConfigMap, error) {
	key := o.namespace + "/" + ref.Name
	if s.run.configMaps == nil {
		s.run.configMaps = map[string]configMapResult{}
	}
	r, ok := s.run.configMaps[key]
	if !ok {
		r.cm, r.err = s.run.client.GetConfigMap(s.run.ctx, o.namespace, ref.Name)
		s.run.configMaps[key] = r
	}
	if r.err != nil {
		return kubeapi.ConfigMap{}, fmt.Errorf("%s container %d: environment variable %q: configmap %s/%s: %w", o.id(), container, variable, o.namespace, ref.Name, r.err)
	}
	return r.cm, nil
}

// clientFor resolves the API client through the lazy holder. Errors are marked
// permanent because a missing environment variable or unreadable CA is config,
// not a transient fault.
func (s *state) clientFor() (*kubeapi.Client, error) {
	client, err := s.lazy.Client()
	if err != nil {
		return nil, pluginerrors.Permanent(err)
	}
	return client, nil
}

// ensureSecretDir lazily creates one 0700 subdirectory under secretsDir for
// this Discoverer instance. Deterministic paths inside it keep retry merges
// intact until Close removes the subdirectory.
func (s *state) ensureSecretDir() (string, error) {
	s.secretSubdirMu.Lock()
	defer s.secretSubdirMu.Unlock()
	if s.secretSubdir != "" {
		return s.secretSubdir, nil
	}
	err := os.MkdirAll(s.secretsDir, 0o700)
	var sub string
	if err == nil {
		sub, err = os.MkdirTemp(s.secretsDir, "run-*")
	}
	if err == nil {
		err = os.Chmod(sub, 0o700)
	}
	if err != nil {
		return "", pluginerrors.Permanent(fmt.Errorf("prepare %s: %w", s.secretsDir, err))
	}
	s.secretSubdir = sub
	return sub, nil
}

// writeSecretFile writes one resolved value under the instance's 0700 secret
// subdirectory as a file only this process can read and returns its path. The
// 0600 file mode and the 0700 directories are a security invariant, not a
// tunable: there is no config field for either, and none may be added.
//
// Its failures are permanent: an unusable secrets path is a deployment fault
// that another attempt answers the same way, and failing only the artifacts
// that need a secret file keeps the rest of the night — a rule that writes
// none (a volume tree) is unaffected.
func (s *state) writeSecretFile(v envValue) (string, error) {
	namespace, err := safeRel(v.namespace)
	if err != nil {
		return "", fmt.Errorf("namespace %q: %w", v.namespace, err)
	}
	rel, err := safeRel(v.file)
	if err != nil {
		return "", err
	}
	sub, err := s.ensureSecretDir()
	if err != nil {
		return "", err
	}
	path := filepath.Join(sub, namespace, rel)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", pluginerrors.Permanent(fmt.Errorf("prepare %s: %w", dir, err))
	}
	// A directory created inside a setgid parent (the tmpfs mounted with fsGroup)
	// inherits the setgid bit on Linux, so the mode is set explicitly: exactly
	// 0700, owner-only, nothing inherited. WriteFile keeps the mode of an
	// existing file, so a file written by an older run is tightened too. The
	// first step that fails is the one reported; each is a permanent fault.
	err = os.Chmod(dir, 0o700)
	if err == nil {
		err = os.WriteFile(path, []byte(v.value), 0o600)
	}
	if err == nil {
		err = os.Chmod(path, 0o600)
	}
	if err != nil {
		return "", pluginerrors.Permanent(fmt.Errorf("prepare %s: %w", path, err))
	}
	return path, nil
}

// safeRel refuses anything that would leave secrets_dir; the names it joins
// come from the cluster, so a path separator in one is a bug or an attack.
func safeRel(p string) (string, error) {
	clean := filepath.Clean(filepath.FromSlash(p))
	if p == "" || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || strings.ContainsAny(p, `\`) {
		return "", fmt.Errorf("secret path %q escapes the secrets directory", p)
	}
	return clean, nil
}

// node is one JSON value of a source config: a string leaf parsed as a
// template, an object or an array of nodes, or a literal copied verbatim — a
// number keeps its exact text, which decoding to float64 would not.
type node struct {
	tmpl *template.Template
	obj  map[string]*node
	arr  []*node
	raw  jsontext.Value
}

// parseSourceConfig parses every string of a source config as a template, so a
// syntax error is reported by `validate`, offline.
func parseSourceConfig(raw jsontext.Value, funcs template.FuncMap, path string) (*node, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%s is empty", path)
	}
	n, err := parseNode(raw, path, funcs)
	if err != nil {
		return nil, err
	}
	if n.obj == nil {
		return nil, fmt.Errorf("%s must be a JSON object", path)
	}
	return n, nil
}

func parseNode(raw jsontext.Value, path string, funcs template.FuncMap) (*node, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%s is empty", path)
	}
	switch trimmed[0] {
	case '{':
		var obj map[string]jsontext.Value
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make(map[string]*node, len(obj))
		for _, k := range keys {
			child, err := parseNode(obj[k], configuration.AppendPointer(path, k), funcs)
			if err != nil {
				return nil, err
			}
			out[k] = child
		}
		return &node{obj: out}, nil
	case '[':
		var arr []jsontext.Value
		if err := json.Unmarshal(trimmed, &arr); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		out := make([]*node, len(arr))
		for i, v := range arr {
			child, err := parseNode(v, configuration.AppendPointer(path, strconv.Itoa(i)), funcs)
			if err != nil {
				return nil, err
			}
			out[i] = child
		}
		return &node{arr: out}, nil
	case '"':
		var text string
		if err := json.Unmarshal(trimmed, &text); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		tmpl, err := template.New(path).Option("missingkey=error").Funcs(funcs).Parse(text)
		if err != nil {
			return nil, err
		}
		// Every definition is checked, called or not: the rule's data is the
		// matched object, and a name it does not have is refused offline.
		if err := configuration.CheckTemplate(tmpl, reflect.TypeFor[objectData](), funcs); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		return &node{tmpl: tmpl}, nil
	default:
		return &node{raw: jsontext.Value(trimmed)}, nil
	}
}

// renderJSON executes every template against the object and rebuilds the
// config as JSON. Object keys are written in sorted order and a literal keeps
// its exact text, so the bytes are as stable as the values they carry —
// marshalling a map would not be (encoding/json/v2 does not sort map keys).
func (n *node) renderJSON(data objectData) (jsontext.Value, error) {
	var buf bytes.Buffer
	w := &jsonWriter{enc: jsontext.NewEncoder(&buf)}
	n.write(w, data)
	if w.err != nil {
		return nil, w.err
	}
	// The encoder terminates every top-level value with a newline.
	return jsontext.Value(bytes.TrimSpace(buf.Bytes())), nil
}

// jsonWriter is one render's JSON output: the encoder, and the failure the
// render stopped at — a template that could not be executed, or the one value
// the encoder refused to write.
type jsonWriter struct {
	enc *jsontext.Encoder
	err error
}

// token writes one structural token — a brace, a bracket, an object key. The
// encoder cannot refuse one: its state is the one this writer maintains, and
// the writer underneath it is a bytes.Buffer, so a refusal would be this
// package's own bug, and must.Do is where that claim is made.
func (w *jsonWriter) token(t jsontext.Token) {
	must.Do(struct{}{}, w.enc.WriteToken(t))
}

// value writes one literal of a source config. It is the exact text of a value
// the strict decoder already read, so the encoder cannot refuse it either.
func (w *jsonWriter) value(v jsontext.Value) {
	must.Do(struct{}{}, w.enc.WriteValue(v))
}

// write renders one node. A member that cannot be rendered ends its object's or
// its array's traversal there: the members after it are not worth rendering into
// a document that is discarded, and the encoder's state is the one this writer
// maintains only as long as every token it wrote was accepted.
func (n *node) write(w *jsonWriter, data objectData) {
	switch {
	case n.tmpl != nil:
		var b strings.Builder
		if err := n.tmpl.Execute(&b, data); err != nil {
			w.err = err
			return
		}
		// What a template rendered is the one thing the encoder can refuse: a
		// label, a Secret's bytes or a variable's value may not be UTF-8, and
		// JSON is — so a value it will not carry fails this object's render.
		if err := w.enc.WriteToken(jsontext.String(b.String())); err != nil {
			w.err = err
		}
	case n.obj != nil:
		w.token(jsontext.BeginObject)
		keys := make([]string, 0, len(n.obj))
		for k := range n.obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			w.token(jsontext.String(k))
			n.obj[k].write(w, data)
			if w.err != nil {
				return
			}
		}
		w.token(jsontext.EndObject)
	case n.arr != nil:
		w.token(jsontext.BeginArray)
		for _, child := range n.arr {
			child.write(w, data)
			if w.err != nil {
				return
			}
		}
		w.token(jsontext.EndArray)
	default:
		w.value(n.raw)
	}
}
