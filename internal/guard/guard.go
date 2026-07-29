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
