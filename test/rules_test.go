package test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"testing"
)

// unlimited are the names in net/http that lead to a request without a time limit.
var unlimited = []string{"Get", "Head", "Post", "PostForm", "Client", "DefaultClient"}

// TestRequestsHaveLimit needs no stack. It reads the other tests, whatever their build tags.
func TestRequestsHaveLimit(t *testing.T) {
	files, err := filepath.Glob("*_test.go")
	if err != nil || len(files) < 2 {
		t.Fatalf("found %v, %v", files, err)
	}
	clients := 0
	for _, name := range files {
		set := token.NewFileSet()
		file, err := parser.ParseFile(set, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if v, ok := n.(*ast.ValueSpec); ok && v.Names[0].Name == "web" {
				clients++
				return false
			}
			if s, ok := n.(*ast.SelectorExpr); ok && slices.Contains(unlimited, s.Sel.Name) {
				if x, ok := s.X.(*ast.Ident); ok && x.Name == "http" {
					t.Errorf("%s: http.%s has no time limit; use web, or askNode for Elasticsearch", set.Position(n.Pos()), s.Sel.Name)
				}
			}
			return true
		})
	}
	if clients != 1 {
		t.Errorf("web is declared %d times, want once", clients)
	}
}
