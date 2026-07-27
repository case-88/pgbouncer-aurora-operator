// Whole-program call-graph extractor (cross-package aware) for the flow map.
// Resolves callees via per-file imports (pkg-qualified) and a global symbol
// table (method names). Node id = "<pkgtail>.<Recv?>.<Name>".
package main

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Node struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Pkg   string `json:"pkg"`
	Recv  string `json:"recv"`
	File  string `json:"file"`
	Line  int    `json:"line"`
}

func pkgtail(dir string) string { return filepath.Base(dir) }

func typeString(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.StarExpr:
		return typeString(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return typeString(t.X)
	case *ast.SelectorExpr:
		return t.Sel.Name
	}
	return ""
}

func main() {
	root := os.Args[1]
	fset := token.NewFileSet()

	type fileMeta struct {
		pkgtail string
		imports map[string]string // alias -> pkgtail
		af      *ast.File
		rel     string
	}
	var files []fileMeta
	nodes := map[string]*Node{}                   // id -> node
	byPkgName := map[string]map[string][]string{} // pkgtail -> name -> []id (funcs, recv=="")
	globalMethod := map[string][]string{}         // method name -> []id (recv!="")

	for _, base := range []string{"internal", "cmd", "api"} {
		filepath.WalkDir(filepath.Join(root, base), func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
				return nil
			}
			af, e := parser.ParseFile(fset, p, nil, 0)
			if e != nil {
				return nil
			}
			dir := filepath.Dir(p)
			pt := pkgtail(dir)
			rel, _ := filepath.Rel(root, p)
			imports := map[string]string{}
			for _, im := range af.Imports {
				ip := strings.Trim(im.Path.Value, "\"")
				alias := filepath.Base(ip)
				if im.Name != nil {
					alias = im.Name.Name
				}
				imports[alias] = filepath.Base(ip)
			}
			files = append(files, fileMeta{pt, imports, af, rel})
			// register decls
			for _, decl := range af.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok {
					continue
				}
				recv := ""
				if fn.Recv != nil && len(fn.Recv.List) > 0 {
					recv = typeString(fn.Recv.List[0].Type)
				}
				name := fn.Name.Name
				id := pt + "."
				if recv != "" {
					id += recv + "."
				}
				id += name
				if _, exists := nodes[id]; !exists {
					nodes[id] = &Node{ID: id, Label: name, Pkg: pt, Recv: recv, File: rel, Line: fset.Position(fn.Pos()).Line}
				}
				if recv == "" {
					if byPkgName[pt] == nil {
						byPkgName[pt] = map[string][]string{}
					}
					byPkgName[pt][name] = append(byPkgName[pt][name], id)
				} else {
					globalMethod[name] = append(globalMethod[name], id)
				}
			}
			return nil
		})
	}

	edgeSet := map[[2]string]bool{}
	commonNoise := map[string]bool{
		"String": true, "Error": true, "DeepCopy": true, "DeepCopyInto": true,
		"DeepCopyObject": true, "Reset": true, "Lock": true, "Unlock": true,
		"RLock": true, "RUnlock": true, "Get": true, "Set": true, "Add": true,
		"Close": true, "Now": true, "Done": true,
	}
	for _, fm := range files {
		for _, decl := range fm.af.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			recv := ""
			if fn.Recv != nil && len(fn.Recv.List) > 0 {
				recv = typeString(fn.Recv.List[0].Type)
			}
			fromID := fm.pkgtail + "."
			if recv != "" {
				fromID += recv + "."
			}
			fromID += fn.Name.Name

			ast.Inspect(fn.Body, func(n ast.Node) bool {
				ce, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch f := ce.Fun.(type) {
				case *ast.Ident:
					// bare call -> same-package func
					if ids, ok := byPkgName[fm.pkgtail][f.Name]; ok {
						for _, to := range ids {
							if to != fromID {
								edgeSet[[2]string{fromID, to}] = true
							}
						}
					}
				case *ast.SelectorExpr:
					if x, ok := f.X.(*ast.Ident); ok {
						if pt, ok := fm.imports[x.Name]; ok {
							// cross-package pkg.Func
							if ids, ok := byPkgName[pt][f.Sel.Name]; ok {
								for _, to := range ids {
									if to != fromID {
										edgeSet[[2]string{fromID, to}] = true
									}
								}
								return true
							}
						}
					}
					// method call value.Method -> global method name (if unambiguous-ish)
					if commonNoise[f.Sel.Name] {
						return true
					}
					if ids, ok := globalMethod[f.Sel.Name]; ok && len(ids) <= 4 {
						for _, to := range ids {
							if to != fromID {
								edgeSet[[2]string{fromID, to}] = true
							}
						}
					}
				}
				return true
			})
		}
	}

	edges := [][2]string{}
	for e := range edgeSet {
		edges = append(edges, e)
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i][0] != edges[j][0] {
			return edges[i][0] < edges[j][0]
		}
		return edges[i][1] < edges[j][1]
	})

	out := map[string]any{"nodes": nodes, "edges": edges}
	enc := json.NewEncoder(os.Stdout)
	enc.Encode(out)
}
