package contracts_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/contracts"
)

// TestGoldenMasters replays golden-masters/ (copied verbatim from the Java
// qits-events-service) against this Go service using Java's exact Freezer rules
// (sticky param UUID numbering, exact-value instant freezing, unique token
// freezing, and body-less SSE header verification), verifying byte-for-byte
// JSON parity including key order for all 34 JSON interactions plus the SSE
// stream interaction. QITS_GOLDEN_UPDATE=true rewrites the recorded answers
// instead; index.json, which names the requests, is edited by hand.
type goldenOp struct {
	OperationID     string            `json:"operationId"`
	Method          string            `json:"method"`
	Path            string            `json:"path"`
	Query           map[string]any    `json:"query"`
	Body            json.RawMessage   `json:"body"`
	Status          int               `json:"status"`
	ResponseHeaders map[string]string `json:"responseHeaders"`
	File            *string           `json:"file"`
	Frozen          struct {
		IDs             []string `json:"ids"`
		Instants        []string `json:"instants"`
		Strings         []string `json:"strings"`
		ResponseHeaders []string `json:"responseHeaders"`
		ListFilteredTo  *string  `json:"listFilteredTo"`
	} `json:"frozen"`
}

// statesDroppingNextCursor matches GoldenMasterRecordingTest.java, which drops
// top-level `nextCursor` on the two 20-item recent-list golden masters.
var statesDroppingNextCursor = map[string]bool{
	"a few recent events": true,
	"no events":           true,
}

func TestGoldenMasters(t *testing.T) {
	root := contracts.RepositoryRoot(".")
	decl, err := contracts.ReadDeclaration(root)
	if err != nil {
		t.Fatal(err)
	}
	if decl.GoldenMasters == "" {
		t.Fatal(".config/qits/release.yml declares no contracts.golden-masters")
	}
	dir := filepath.Join(root, decl.GoldenMasters)
	raw, err := os.ReadFile(filepath.Join(dir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var index struct {
		States []struct {
			Name       string            `json:"name"`
			Slug       string            `json:"slug"`
			Params     map[string]string `json:"params"`
			Operations []goldenOp        `json:"operations"`
		} `json:"states"`
	}
	if err := json.Unmarshal(raw, &index); err != nil {
		t.Fatal(err)
	}

	env, s, prepare := start(t)
	handlers := s.handlers()
	named := map[string]bool{"index.json": true}
	n := 0

	for _, st := range index.States {
		for _, op := range st.Operations {
			n++
			if op.File != nil {
				named[*op.File] = true
			}
			t.Run(st.Slug+"/"+op.OperationID, func(t *testing.T) {
				setupFn, ok := handlers[st.Name]
				if !ok {
					t.Fatalf("no provider state %q", st.Name)
				}
				s.reset()
				setup := setupFn()
				replayGolden(t, env.URL, prepare, dir, st.Name, st.Params, setup, op)
			})
		}
	}
	if n == 0 {
		t.Fatal("the index records no interaction")
	}
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		if !named[filepath.ToSlash(rel)] {
			t.Errorf("%s is a golden master no interaction of the index records", rel)
		}
		return nil
	})
	t.Logf("%d recorded interactions replayed", n)
}

var templateParam = regexp.MustCompile(`\{([A-Za-z][A-Za-z0-9]*)\}`)

func stringParams(params map[string]any) map[string]string {
	out := make(map[string]string, len(params))
	for k, v := range params {
		out[k] = fmt.Sprint(v)
	}
	return out
}

func replayGolden(t *testing.T, baseURL string, prepare func(*http.Request), dir, state string, committedParams map[string]string, setup stateSetup, op goldenOp) {
	t.Helper()
	params := stringParams(setup.params)
	expand := func(s string) string {
		return templateParam.ReplaceAllStringFunc(s, func(m string) string {
			v, ok := params[m[1:len(m)-1]]
			if !ok {
				t.Fatalf("%s names %s, which state %q does not return", s, m, state)
			}
			return v
		})
	}

	target := baseURL + expand(op.Path)
	if len(op.Query) > 0 {
		q := url.Values{}
		keys := make([]string, 0, len(op.Query))
		for k := range op.Query {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			switch v := op.Query[k].(type) {
			case []any:
				for _, e := range v {
					q.Add(k, expand(fmt.Sprint(e)))
				}
			default:
				q.Add(k, expand(fmt.Sprint(v)))
			}
		}
		target += "?" + q.Encode()
	}

	var body io.Reader
	if len(op.Body) > 0 && string(op.Body) != "null" {
		body = strings.NewReader(expand(string(op.Body)))
	}
	req, err := http.NewRequestWithContext(t.Context(), op.Method, target, body)
	if err != nil {
		t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	prepare(req)

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	if res.StatusCode != op.Status {
		answer, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		t.Fatalf("%s %s in state %q answered %d, want %d: %s", op.Method, op.Path, state, res.StatusCode, op.Status, answer)
	}

	// Body-less interaction (SSE stream): check response headers and drop the connection immediately.
	if op.File == nil {
		for k, want := range op.ResponseHeaders {
			if got := res.Header.Get(k); got != want {
				t.Fatalf("%s header %s = %q, want %q", op.OperationID, k, got, want)
			}
		}
		return
	}

	answer, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(*op.File)))
	if err != nil && os.Getenv("QITS_GOLDEN_UPDATE") != "true" {
		t.Fatal(err)
	}

	got := decodeOrdered(t, answer)
	if statesDroppingNextCursor[state] && op.OperationID == "listEvents" {
		if o, ok := got.(*ordered); ok {
			o.deleteKey("nextCursor")
		}
	}
	if op.Frozen.ListFilteredTo != nil {
		got = filterTo(t, got, *op.Frozen.ListFilteredTo, params)
	}

	freezer := newEventsFreezer().seed(params, committedParams).uniqueTokens(setup.tokens)
	got = freezer.freeze(got)
	if os.Getenv("QITS_GOLDEN_UPDATE") == "true" {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(*op.File)), []byte(renderOrdered(got)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want := decodeOrdered(t, committed)

	if g, w := renderOrdered(got), renderOrdered(want); g != w {
		t.Fatalf("%s in state %q answered, frozen:\n%s\nthe golden master %s records:\n%s", op.OperationID, state, g, *op.File, w)
	}
}

// ordered is a JSON object preserving key order.
type ordered struct {
	keys []string
	vals map[string]any
}

func (o *ordered) deleteKey(key string) {
	if _, ok := o.vals[key]; !ok {
		return
	}
	delete(o.vals, key)
	out := o.keys[:0]
	for _, k := range o.keys {
		if k != key {
			out = append(out, k)
		}
	}
	o.keys = out
}

func decodeOrdered(t *testing.T, raw []byte) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	v, err := decodeValue(dec)
	if err != nil {
		t.Fatalf("no JSON (%v): %s", err, raw)
	}
	return v
}

func decodeValue(dec *json.Decoder) (any, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch d := tok.(type) {
	case json.Delim:
		if d == '[' {
			list := []any{}
			for dec.More() {
				v, err := decodeValue(dec)
				if err != nil {
					return nil, err
				}
				list = append(list, v)
			}
			_, err := dec.Token()
			return list, err
		}
		o := &ordered{vals: map[string]any{}}
		for dec.More() {
			k, err := dec.Token()
			if err != nil {
				return nil, err
			}
			v, err := decodeValue(dec)
			if err != nil {
				return nil, err
			}
			o.keys = append(o.keys, k.(string))
			o.vals[k.(string)] = v
		}
		_, err := dec.Token()
		return o, err
	}
	return tok, nil
}

func renderOrdered(v any) string {
	var b strings.Builder
	var walk func(v any, indent string)
	walk = func(v any, indent string) {
		switch t := v.(type) {
		case *ordered:
			if len(t.keys) == 0 {
				b.WriteString("{}")
				return
			}
			b.WriteString("{\n")
			for i, k := range t.keys {
				kb, _ := json.Marshal(k)
				b.WriteString(indent + "  " + string(kb) + ": ")
				walk(t.vals[k], indent+"  ")
				if i < len(t.keys)-1 {
					b.WriteString(",")
				}
				b.WriteString("\n")
			}
			b.WriteString(indent + "}")
		case []any:
			if len(t) == 0 {
				b.WriteString("[]")
				return
			}
			b.WriteString("[\n")
			for i, e := range t {
				b.WriteString(indent + "  ")
				walk(e, indent+"  ")
				if i < len(t)-1 {
					b.WriteString(",")
				}
				b.WriteString("\n")
			}
			b.WriteString(indent + "]")
		default:
			raw, _ := json.Marshal(t)
			b.Write(raw)
		}
	}
	walk(v, "")
	return b.String()
}

var (
	uuidPattern    = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	frozenIDRe     = regexp.MustCompile(`^00000000-0000-4000-8000-[0-9a-f]{12}$`)
	instantPattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:\d{2})$`)
)

// eventsFreezer mirrors Java's Freezer.java exactly: sticky param UUID
// numbering against committedParams, exact-value instant freezing, and
// left-to-right unique token freezing.
type eventsFreezer struct {
	ids        map[string]string
	usedFrozen map[string]bool
	highestID  int
	tokenOrder []string
	tokens     map[string]string
	tokenCount int
}

func newEventsFreezer() *eventsFreezer {
	return &eventsFreezer{
		ids:        map[string]string{},
		usedFrozen: map[string]bool{},
		tokens:     map[string]string{},
	}
}

func frozenID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", n)
}

func (f *eventsFreezer) seed(params, committed map[string]string) *eventsFreezer {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		raw := uuidPattern.FindAllString(params[k], -1)
		nums := frozenNumbers(committed[k])
		if len(raw) == 0 || len(raw) != len(nums) {
			continue
		}
		for i, u := range raw {
			orig := strings.ToLower(u)
			n := nums[i]
			fid := frozenID(n)
			if _, exists := f.ids[orig]; exists || f.usedFrozen[fid] {
				continue
			}
			f.ids[orig] = fid
			f.usedFrozen[fid] = true
			if n > f.highestID {
				f.highestID = n
			}
		}
	}
	for _, k := range keys {
		f.freezeIDs(params[k])
	}
	return f
}

func frozenNumbers(committed string) []int {
	matches := uuidPattern.FindAllString(committed, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]int, 0, len(matches))
	for _, id := range matches {
		if !frozenIDRe.MatchString(id) {
			return nil
		}
		n, err := strconv.ParseInt(id[len(id)-12:], 16, 64)
		if err != nil || n <= 0 || n > math.MaxInt32 || frozenID(int(n)) != id {
			return nil
		}
		out = append(out, int(n))
	}
	return out
}

func (f *eventsFreezer) uniqueTokens(vals []string) *eventsFreezer {
	for _, tok := range vals {
		if tok == "" {
			continue
		}
		if _, exists := f.tokens[tok]; !exists {
			f.tokenOrder = append(f.tokenOrder, tok)
			f.tokens[tok] = ""
		}
	}
	return f
}

func (f *eventsFreezer) freeze(v any) any {
	switch t := v.(type) {
	case string:
		if instantPattern.MatchString(t) {
			return "2026-01-01T00:00:00Z"
		}
		return f.freezeTokens(f.freezeIDs(t))
	case []any:
		for i := range t {
			t[i] = f.freeze(t[i])
		}
	case *ordered:
		for _, k := range t.keys {
			t.vals[k] = f.freeze(t.vals[k])
		}
	}
	return v
}

func (f *eventsFreezer) freezeIDs(s string) string {
	return uuidPattern.ReplaceAllStringFunc(s, func(u string) string {
		orig := strings.ToLower(u)
		if fid, ok := f.ids[orig]; ok {
			return fid
		}
		f.highestID++
		fid := frozenID(f.highestID)
		f.ids[orig] = fid
		f.usedFrozen[fid] = true
		return fid
	})
}

func (f *eventsFreezer) freezeTokens(s string) string {
	if len(f.tokenOrder) == 0 {
		return s
	}
	var out strings.Builder
	from := 0
	for {
		earliest := ""
		at := len(s) + 1
		for _, tok := range f.tokenOrder {
			if i := strings.Index(s[from:], tok); i >= 0 && from+i < at {
				at = from + i
				earliest = tok
			}
		}
		if earliest == "" {
			out.WriteString(s[from:])
			return out.String()
		}
		rep := f.tokens[earliest]
		if rep == "" {
			f.tokenCount++
			rep = fmt.Sprintf("%0*x", len(earliest), f.tokenCount)
			f.tokens[earliest] = rep
		}
		out.WriteString(s[from:at])
		out.WriteString(rep)
		from = at + len(earliest)
	}
}

func filterTo(t *testing.T, v any, path string, params map[string]string) any {
	t.Helper()
	if !strings.HasPrefix(path, "$.") {
		t.Fatalf("unsupported listFilteredTo %q", path)
	}
	parts := strings.Split(strings.TrimPrefix(path, "$."), ".")
	node := v
	for _, k := range parts[:len(parts)-1] {
		o, ok := node.(*ordered)
		if !ok {
			t.Fatalf("listFilteredTo %s leads to no array", path)
		}
		node = o.vals[k]
	}
	o, ok := node.(*ordered)
	if !ok {
		t.Fatalf("listFilteredTo %s leads to no array", path)
	}
	list, _ := o.vals[parts[len(parts)-1]].([]any)
	vals := make([]string, 0, len(params))
	for _, p := range params {
		if p != "" {
			vals = append(vals, p)
		}
	}
	kept := []any{}
	for _, e := range list {
		raw := renderOrdered(e)
		for _, p := range vals {
			if strings.Contains(raw, p) {
				kept = append(kept, e)
				break
			}
		}
	}
	o.vals[parts[len(parts)-1]] = kept
	return v
}
