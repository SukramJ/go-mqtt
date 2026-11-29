// SPDX-License-Identifier: MIT
// Copyright (C) 2026 OpenCCU-Loom authors.

package mqtt

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestLibraryDoesNotImportTesting keeps "testing" (and its
// sub-packages) out of the library build: no non-test .go file of the
// root package or of protocol/ may import it, so a consumer binary does
// not link it. A static check over the import lists (go/parser), so it
// needs no go toolchain on PATH.
func TestLibraryDoesNotImportTesting(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	checked := 0
	for _, dir := range []string{".", "protocol"} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read dir %s: %v", dir, err)
		}
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			path := filepath.Join(dir, name)
			f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("parse %s: %v", path, err)
			}
			checked++
			for _, imp := range f.Imports {
				p, err := strconv.Unquote(imp.Path.Value)
				if err != nil {
					t.Fatalf("%s: import path %s: %v", path, imp.Path.Value, err)
				}
				if p == "testing" || strings.HasPrefix(p, "testing/") {
					t.Errorf("%s imports %q: the library build must not link the testing package", path, p)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no non-test .go files found; the check ran in the wrong directory")
	}
}
