// Package guard turns the layer boundaries in docs/spec/boundaries.md into
// checks that fail the build.
//
// The boundaries used to be prose. Prose loses: code that violates it still
// compiles, still passes its tests, and only shows up as a strange bug months
// later. Anything expressible as a type belongs in a type; what is left over
// lands here.
package guard

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Finding is one violation, reported where a reader can go look at it.
type Finding struct {
	Pos  string // file:line
	Kind string // "import" or "call"
	What string // the offending import path or selector
}

func (f Finding) String() string {
	return fmt.Sprintf("%s: forbidden %s %s", f.Pos, f.Kind, f.What)
}

// Rules is what a package may not reach for.
type Rules struct {
	// Imports are matched as a whole path or as a parent of one, so "net"
	// covers "net/http" and "k8s.io/" covers everything below it.
	Imports []string
	// Calls are written as they appear in source, e.g. "time.Now".
	Calls []string
}

// Scan parses the Go files directly in dir and reports what breaks rules.
//
// Test files are skipped. A test may reasonably build a fixture out of the
// real clock; production code may not, and that is the line worth guarding.
func Scan(dir string, rules Rules) ([]Finding, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	fset := token.NewFileSet()
	var findings []Finding

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		path := filepath.Join(dir, name)
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return nil, err
		}

		at := func(p token.Pos) string {
			pos := fset.Position(p)
			return fmt.Sprintf("%s:%d", filepath.ToSlash(path), pos.Line)
		}

		for _, imp := range file.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return nil, err
			}
			// An alias on a guarded package would let a rename walk straight
			// past the call check below, so treat aliasing time as a finding
			// in its own right.
			if imp.Name != nil && p == "time" {
				findings = append(findings, Finding{at(imp.Pos()), "import", `time aliased as "` + imp.Name.Name + `"`})
			}
			for _, bad := range rules.Imports {
				if importMatches(p, bad) {
					findings = append(findings, Finding{at(imp.Pos()), "import", p})
					break
				}
			}
		}

		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			name := pkg.Name + "." + sel.Sel.Name
			for _, bad := range rules.Calls {
				if name == bad {
					findings = append(findings, Finding{at(call.Pos()), "call", name})
					break
				}
			}
			return true
		})
	}

	return findings, nil
}

// importMatches reports whether path is pattern or sits underneath it.
func importMatches(path, pattern string) bool {
	pattern = strings.TrimSuffix(pattern, "/")
	return path == pattern || strings.HasPrefix(path, pattern+"/")
}

// ExportedFuncs lists the exported functions a package declares, methods
// included as "Receiver.Method".
//
// Types are deliberately not counted. A value that crosses a boundary needs a
// name, so the data types have to be exported; behaviour crossing a boundary
// is the thing the boundary is about. docs/spec/boundaries.md draws the line
// there and this is the half of it a test can see.
func ExportedFuncs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	fset := token.NewFileSet()
	var names []string

	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, err
		}

		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !fn.Name.IsExported() {
				continue
			}
			if fn.Recv == nil {
				names = append(names, fn.Name.Name)
				continue
			}
			names = append(names, recvName(fn.Recv)+"."+fn.Name.Name)
		}
	}

	sort.Strings(names)
	return names, nil
}

func recvName(recv *ast.FieldList) string {
	if len(recv.List) == 0 {
		return "?"
	}
	t := recv.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	if id, ok := t.(*ast.Ident); ok {
		return id.Name
	}
	return "?"
}

// docFence is the info string of the fenced block in boundaries.md that
// carries the forbidden list in machine-readable form.
const docFence = "```guard"

// RulesFromDoc reads the forbidden list out of a markdown file.
//
// The list exists twice on purpose: once in Go so Scan can use it, once in the
// doc so a reader can see what is banned and go argue with it. Duplication is
// only safe when something notices divergence, which is what the test pairing
// this with the Go table does.
//
// Why it matters: an import ban that lived only in the Go table once picked up
// a code comment as its whole justification, and an ADR then cited that comment
// as though a decision had been made. Nothing had been decided.
//
// Lines look like:
//
//	control  import  k8s.io/ net os
//	control  call    time.Now time.Since
//
// A package may repeat a (package, kind) pair across lines; entries union.
// Import paths inside the module are written without the module prefix.
func RulesFromDoc(path, module string) (map[string]Rules, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	out := map[string]Rules{}
	inFence := false

	for i, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if !inFence {
			inFence = trimmed == docFence
			continue
		}
		if strings.HasPrefix(trimmed, "```") {
			inFence = false
			continue
		}
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}

		fields := strings.Fields(trimmed)
		if len(fields) < 3 {
			return nil, fmt.Errorf("%s:%d: want `<package> import|call <entry>...`, got %q", path, i+1, trimmed)
		}

		pkg, kind, entries := fields[0], fields[1], fields[2:]
		rules := out[pkg]
		switch kind {
		case "import":
			for _, e := range entries {
				rules.Imports = append(rules.Imports, qualify(e, module))
			}
		case "call":
			rules.Calls = append(rules.Calls, entries...)
		default:
			return nil, fmt.Errorf("%s:%d: kind must be import or call, got %q", path, i+1, kind)
		}
		out[pkg] = rules
	}

	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no %s block found", path, docFence)
	}
	return out, nil
}

// qualify puts the module prefix back on our own packages. Everything else —
// stdlib, external modules — is written in the doc exactly as it appears in an
// import statement and stays as-is.
func qualify(entry, module string) string {
	if strings.HasPrefix(entry, "internal/") || strings.HasPrefix(entry, "api/") {
		return module + "/" + entry
	}
	return entry
}
