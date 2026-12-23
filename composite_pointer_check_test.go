// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package iceberg_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// StructType, ListType and MapType are values, but their pointer types still
// implement iceberg.Type through the value method set. So a type switch case
// or type assertion on *StructType compiles and never matches, and a
// *StructType stored as a type is missed by every such switch. This test walks
// every Go file in the module and rejects any pointer to these types outside
// method receivers, including new(T) and &T{}.
func TestNoPointerCompositeTypeChecks(t *testing.T) {
	composite := map[string]bool{"StructType": true, "ListType": true, "MapType": true}
	fset := token.NewFileSet()
	var problems []string

	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
				return filepath.SkipDir
			}

			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}

		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}

		// Unqualified names only refer to the iceberg types in the root
		// package; elsewhere they must go through the iceberg import.
		rootPkg := filepath.Dir(path) == "." && file.Name.Name == "iceberg"
		icebergName := ""
		for _, imp := range file.Imports {
			if p, _ := strconv.Unquote(imp.Path.Value); p == "github.com/apache/iceberg-go" {
				icebergName = "iceberg"
				if imp.Name != nil {
					icebergName = imp.Name.Name
				}
			}
		}

		isComposite := func(e ast.Expr) bool {
			switch e := e.(type) {
			case *ast.Ident:
				return rootPkg && composite[e.Name]
			case *ast.SelectorExpr:
				x, ok := e.X.(*ast.Ident)

				return ok && icebergName != "" && x.Name == icebergName && composite[e.Sel.Name]
			}

			return false
		}
		isPointer := func(e ast.Expr) bool {
			star, ok := e.(*ast.StarExpr)

			return ok && isComposite(star.X)
		}
		report := func(n ast.Node, what string) {
			problems = append(problems, fset.Position(n.Pos()).String()+": "+what)
		}

		// Receivers are allowed; switch cases and assertions get their own
		// message. Parents are visited first, so they mark these nodes before
		// the general *T check reaches them.
		handled := map[ast.Node]bool{}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.FuncDecl:
				if n.Recv != nil {
					for _, f := range n.Recv.List {
						handled[f.Type] = true
					}
				}
			case *ast.TypeSwitchStmt:
				for _, stmt := range n.Body.List {
					for _, e := range stmt.(*ast.CaseClause).List {
						if isPointer(e) {
							report(e, "type switch case on a pointer composite type")
							handled[e] = true
						}
					}
				}
			case *ast.TypeAssertExpr:
				if n.Type != nil && isPointer(n.Type) {
					report(n, "type assertion to a pointer composite type")
					handled[n.Type] = true
				}
			case *ast.StarExpr:
				if !handled[n] && isComposite(n.X) {
					report(n, "pointer to a composite type")
				}
			case *ast.CallExpr:
				if fn, ok := n.Fun.(*ast.Ident); ok && fn.Name == "new" && len(n.Args) == 1 && isComposite(n.Args[0]) {
					report(n, "new of a composite type")
				}
			case *ast.UnaryExpr:
				if lit, ok := n.X.(*ast.CompositeLit); ok && n.Op == token.AND && isComposite(lit.Type) {
					report(n, "address of a composite type literal")
				}
			}

			return true
		})

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, p := range problems {
		t.Error(p)
	}
}
