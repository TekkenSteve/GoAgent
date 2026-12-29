// Command agentos-api writes a deterministic snapshot of the exported surface
// of the public agentos packages, one text file per package under the output
// directory. `make check-api-surface` fails when those packages changed
// without a regenerated snapshot, so every public-contract change is visible
// in review instead of hiding in a diff of implementation files.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	_dirPerm  = 0o755
	_filePerm = 0o644
)

var errNoPackage = errors.New("agentos-api: no Go files parsed in package directory")

// publicPackages lists every importable agentos package, in snapshot order.
// The list is explicit on purpose: which packages are public is a reviewed
// decision, not a glob.
func publicPackages() []string {
	return []string{
		"agentos",
		"agentos/core",
		"agentos/control",
		"agentos/process",
		"agentos/platform",
		"agentos/conversation",
		"agentos/stream",
		"agentos/nexusapi",
		"agentos/temporal",
	}
}

func main() {
	outDir := flag.String("out", "docs/api-surface", "directory receiving the snapshot files")

	flag.Parse()

	if err := run(*outDir); err != nil {
		fmt.Fprintf(os.Stderr, "agentos-api: %v\n", err)

		os.Exit(1)
	}
}

func run(outDir string) error {
	if err := os.MkdirAll(outDir, _dirPerm); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}

	for _, pkgDir := range publicPackages() {
		snapshot, err := renderPackage(pkgDir)
		if err != nil {
			return err
		}

		path := filepath.Join(outDir, snapshotFileName(pkgDir))
		if err := os.WriteFile(path, []byte(snapshot), _filePerm); err != nil {
			return fmt.Errorf("write %s: %w", path, err)
		}
	}

	return nil
}

// snapshotFileName maps a package directory to its snapshot file name:
// agentos/core → agentos_core.txt.
func snapshotFileName(pkgDir string) string {
	return strings.ReplaceAll(pkgDir, "/", "_") + ".txt"
}

func renderPackage(pkgDir string) (string, error) {
	fset := token.NewFileSet()

	decls, err := parseExportedDecls(fset, pkgDir)
	if err != nil {
		return "", err
	}

	return assembleSnapshot(decls, fset, pkgDir), nil
}

// parsedPackage is the flat declaration set a snapshot needs, already reduced
// to exported declarations.
type parsedPackage struct {
	Consts   []namedDecl
	Vars     []namedDecl
	Types    []namedDecl
	Methods  map[string][]namedDecl
	Funcs    []namedDecl
	HasFiles bool
}

type namedDecl struct {
	name string
	decl ast.Decl
}

func parseExportedDecls(fset *token.FileSet, pkgDir string) (*parsedPackage, error) {
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", pkgDir, err)
	}

	pkg := &parsedPackage{
		Methods: map[string][]namedDecl{},
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, filepath.Join(pkgDir, entry.Name()), nil, parser.ParseComments)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", entry.Name(), err)
		}

		pkg.HasFiles = true
		collectFileDecls(pkg, file)
	}

	if !pkg.HasFiles {
		return nil, fmt.Errorf("%w: %s", errNoPackage, pkgDir)
	}

	sortPackage(pkg)

	return pkg, nil
}

func collectFileDecls(pkg *parsedPackage, file *ast.File) {
	for _, decl := range file.Decls {
		switch typed := decl.(type) {
		case *ast.FuncDecl:
			collectFuncDecl(pkg, typed)
		case *ast.GenDecl:
			collectGenDecl(pkg, typed)
		default:
		}
	}
}

func collectFuncDecl(pkg *parsedPackage, fn *ast.FuncDecl) {
	if !fn.Name.IsExported() {
		return
	}

	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		pkg.Funcs = append(pkg.Funcs, namedDecl{name: fn.Name.Name, decl: fn})

		return
	}

	recv := receiverTypeName(fn)
	if recv == "" || (!ast.IsExported(recv) && fn.Name.IsExported()) {
		// Exported methods on unexported types are not part of the surface a
		// consumer can reach; skip them rather than promising them.
		return
	}

	pkg.Methods[recv] = append(pkg.Methods[recv], namedDecl{name: fn.Name.Name, decl: fn})
}

func collectGenDecl(pkg *parsedPackage, decl *ast.GenDecl) {
	specs := make([]ast.Spec, 0, len(decl.Specs))

	for _, spec := range decl.Specs {
		if ident := specIdent(spec); ident != nil && ident.IsExported() {
			specs = append(specs, spec)
		}
	}

	if len(specs) == 0 {
		return
	}

	named := namedDecl{name: specIdent(specs[0]).Name, decl: decl}

	if decl.Tok == token.CONST {
		pkg.Consts = append(pkg.Consts, named)

		return
	}

	if decl.Tok == token.VAR {
		pkg.Vars = append(pkg.Vars, named)

		return
	}

	if decl.Tok == token.TYPE {
		pkg.Types = append(pkg.Types, named)
	}
}

// specIdent returns the declaring identifier of a spec, or nil for specs the
// snapshot does not model.
func specIdent(spec ast.Spec) *ast.Ident {
	switch typed := spec.(type) {
	case *ast.TypeSpec:
		return typed.Name
	case *ast.ValueSpec:
		if len(typed.Names) == 0 {
			return nil
		}

		return typed.Names[0]
	default:
		return nil
	}
}

// receiverTypeName unwraps pointers and type-parameter lists to the base
// receiver type name, e.g. `func (r *Run[T]) Start` → Run.
func receiverTypeName(fn *ast.FuncDecl) string {
	expr := fn.Recv.List[0].Type

	for {
		switch typed := expr.(type) {
		case *ast.StarExpr:
			expr = typed.X
		case *ast.IndexExpr:
			expr = typed.X
		case *ast.IndexListExpr:
			expr = typed.X
		case *ast.Ident:
			return typed.Name
		default:
			return ""
		}
	}
}

func sortPackage(pkg *parsedPackage) {
	sortNamed := func(decls []namedDecl) {
		slices.SortFunc(decls, func(a, b namedDecl) int {
			return strings.Compare(a.name, b.name)
		})
	}

	sortNamed(pkg.Consts)
	sortNamed(pkg.Vars)
	sortNamed(pkg.Types)
	sortNamed(pkg.Funcs)

	for _, methods := range pkg.Methods {
		sortNamed(methods)
	}
}

// assembleSnapshot renders the declarations in a fixed order: constants,
// variables, types (each followed by its methods), then functions. Sorting is
// by name, so the output only changes when the surface itself changes.
func assembleSnapshot(pkg *parsedPackage, fset *token.FileSet, pkgDir string) string {
	var b strings.Builder

	b.WriteString("# github.com/TekkenSteve/GoAgent/")
	b.WriteString(pkgDir)
	b.WriteString(" — exported surface snapshot\n")
	b.WriteString("# Regenerate with `make api-surface`. Do not edit by hand.\n\n")

	writeSection(&b, fset, "constants", pkg.Consts)
	writeSection(&b, fset, "variables", pkg.Vars)

	for _, typ := range pkg.Types {
		writeDecl(&b, fset, typ.decl)

		for _, method := range pkg.Methods[typ.name] {
			writeDecl(&b, fset, method.decl)
		}
	}

	writeSection(&b, fset, "functions", pkg.Funcs)

	return b.String()
}

func writeSection(b *strings.Builder, fset *token.FileSet, heading string, decls []namedDecl) {
	if len(decls) == 0 {
		return
	}

	b.WriteString("// ")
	b.WriteString(heading)
	b.WriteString("\n\n")

	for _, decl := range decls {
		writeDecl(b, fset, decl.decl)
	}
}

func writeDecl(b *strings.Builder, fset *token.FileSet, decl ast.Decl) {
	var buf bytes.Buffer
	if err := format.Node(&buf, fset, decl); err != nil {
		// A declaration that cannot be reprinted after a successful parse is
		// a tool bug; saying so beats emitting a silent gap.
		fmt.Fprintf(b, "// agentos-api: cannot format declaration: %v\n\n", err)

		return
	}

	b.WriteString(buf.String())
	b.WriteString("\n")
}
