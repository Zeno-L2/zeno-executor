package state

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
)

const triePkg = "github.com/zenon-network/go-zenon/common/trie"

const executorModule = "github.com/Zeno-L2/zeno-executor"

// allowedTrie names the trie identifiers production code may use; a
// method is "Type.Method". A value whose type is a trie named type is
// allowed only if that type's name is in the map.
var allowedTrie = map[string]bool{
	"Path": true, "RootOfLeaves": true, "ProveByPath": true,
	"VerifyProofByPath": true, "VerifyAbsenceByPath": true,
	"CompactTree": true, "NewCompactTree": true,
	"CompactTree.Insert": true, "CompactTree.Delete": true,
	"CompactTree.Root": true, "CompactTree.ProveByPath": true,
}

// trieUses counts the allowed trie identifiers that trieViolations
// saw, so a check that sees nothing is detectable.
var trieUses = map[string]int{}

type listedPkg struct {
	ImportPath, Dir, Export           string
	GoFiles, IgnoredGoFiles, CgoFiles []string
	Imports                           []string
	Module                            *struct{ Path string }
	Error                             *struct{ Err string }
}

// listModule returns the executor module's packages and their
// dependencies, with export data, for goos and the build tags in tags
// (comma-separated, may be empty) with cgo off.
func listModule(t *testing.T, goos, tags string) []listedPkg {
	t.Helper()
	cmd := exec.Command("go", "list", "-e", "-deps", "-export", "-tags", tags,
		"-json=ImportPath,Dir,GoFiles,IgnoredGoFiles,CgoFiles,Imports,Export,Module,Error",
		executorModule+"/...")
	cmd.Env = append(os.Environ(), "GOOS="+goos, "CGO_ENABLED=0")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("GOOS=%s go list: %v", goos, err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("GOOS=%s go list: %v", goos, err)
	}
	var pkgs []listedPkg
	dec := json.NewDecoder(out)
	for {
		var p listedPkg
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("GOOS=%s go list: decoding: %v", goos, err)
		}
		pkgs = append(pkgs, p)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("GOOS=%s go list: %v\n%s", goos, err, stderr.String())
	}
	return pkgs
}

// exportImporter imports packages from the export data that go list
// reported.
func exportImporter(fset *token.FileSet, pkgs []listedPkg) types.Importer {
	exports := map[string]string{}
	for _, p := range pkgs {
		if p.Export != "" {
			exports[p.ImportPath] = p.Export
		}
	}
	lookup := func(path string) (io.ReadCloser, error) {
		file, ok := exports[path]
		if !ok {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	}
	return importer.ForCompiler(fset, "gc", lookup)
}

func trieNamed(typ types.Type) *types.Named {
	for {
		switch u := types.Unalias(typ).(type) {
		case *types.Pointer:
			typ = u.Elem()
		case *types.Named:
			if u.Obj().Pkg() != nil && u.Obj().Pkg().Path() == triePkg {
				return u
			}
			return nil
		default:
			return nil
		}
	}
}

// trieKey returns the allowedTrie key of an object of triePkg.
func trieKey(obj types.Object) string {
	if fn, ok := obj.(*types.Func); ok {
		if recv := fn.Type().(*types.Signature).Recv(); recv != nil {
			typ := recv.Type()
			if ptr, ok := typ.(*types.Pointer); ok {
				typ = ptr.Elem()
			}
			if named, ok := types.Unalias(typ).(*types.Named); ok {
				return named.Obj().Name() + "." + fn.Name()
			}
		}
	}
	return obj.Name()
}

// trieViolations type-checks files as package path and returns one
// "file:line: trie.<key>" entry per use of a trie identifier or value
// that allowedTrie does not name.
func trieViolations(fset *token.FileSet, path string, files []*ast.File, imp types.Importer) ([]string, error) {
	info := &types.Info{
		Uses:  map[*ast.Ident]types.Object{},
		Types: map[ast.Expr]types.TypeAndValue{},
	}
	conf := types.Config{Importer: imp, Sizes: types.SizesFor("gc", runtime.GOARCH)}
	if _, err := conf.Check(path, fset, files, info); err != nil {
		return nil, fmt.Errorf("type-checking %s: %w", path, err)
	}
	var out []string
	report := func(pos token.Pos, key string) {
		if allowedTrie[key] {
			trieUses[key]++
			return
		}
		p := fset.Position(pos)
		out = append(out, fmt.Sprintf("%s:%d: trie.%s", p.Filename, p.Line, key))
	}
	for id, obj := range info.Uses {
		if obj.Pkg() != nil && obj.Pkg().Path() == triePkg {
			report(id.Pos(), trieKey(obj))
		}
	}
	for expr, tv := range info.Types {
		if named := trieNamed(tv.Type); named != nil {
			report(expr.Pos(), named.Obj().Name())
		}
	}
	sort.Strings(out)
	return out, nil
}

// trieWrapperViolations reports each package outside the executor
// module, other than the trie package itself, that an executor package
// reaches through its imports and that imports the trie package. Such
// a package can wrap the key-hashed trie API without naming it in the
// executor's own code.
func trieWrapperViolations(pkgs []listedPkg) []string {
	byPath := map[string]listedPkg{}
	for _, p := range pkgs {
		byPath[p.ImportPath] = p
	}
	var out []string
	for _, root := range pkgs {
		if root.Module == nil || root.Module.Path != executorModule {
			continue
		}
		seen := map[string]bool{}
		queue := []string{root.ImportPath}
		for len(queue) > 0 {
			cur := byPath[queue[0]]
			queue = queue[1:]
			for _, imp := range cur.Imports {
				if seen[imp] {
					continue
				}
				seen[imp] = true
				dep, ok := byPath[imp]
				if !ok {
					continue
				}
				queue = append(queue, imp)
				if dep.ImportPath == triePkg || (dep.Module != nil && dep.Module.Path == executorModule) {
					continue
				}
				for _, di := range dep.Imports {
					if di == triePkg {
						out = append(out, fmt.Sprintf("%s reaches %s, which imports the trie package", root.ImportPath, dep.ImportPath))
						break
					}
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

func TestOnlyPathNativeTrieAPI(t *testing.T) {
	// Reading every directory makes go test's result cache depend on
	// the module's file list, so a new file reruns the check.
	if err := filepath.WalkDir("../..", func(path string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() && path != "../.." && strings.HasPrefix(d.Name(), ".") {
			return filepath.SkipDir
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for k := range trieUses {
		delete(trieUses, k)
	}
	ignored := map[string]int{}
	checked := map[string]bool{}
	// The devnet image is a linux build with the devnet tag, so that
	// build is checked too, and a devnet-only file is not left
	// unchecked.
	builds := []struct{ goos, tags string }{{"linux", ""}, {"darwin", ""}, {"linux", "devnet"}}
	for _, b := range builds {
		goos := b.goos
		if b.tags != "" {
			goos += " -tags " + b.tags
		}
		pkgs := listModule(t, b.goos, b.tags)
		for _, v := range trieWrapperViolations(pkgs) {
			t.Errorf("GOOS=%s %s", goos, v)
		}
		fset := token.NewFileSet()
		imp := exportImporter(fset, pkgs)
		for _, p := range pkgs {
			if p.Module == nil || p.Module.Path != executorModule {
				continue
			}
			if len(p.CgoFiles) > 0 {
				t.Errorf("GOOS=%s %s has cgo files %v", goos, p.ImportPath, p.CgoFiles)
			}
			for _, f := range p.IgnoredGoFiles {
				if !strings.HasSuffix(f, "_test.go") {
					ignored[filepath.Join(p.Dir, f)]++
				}
			}
			if len(p.GoFiles) == 0 {
				continue
			}
			if p.Error != nil {
				t.Errorf("GOOS=%s %s: %s", goos, p.ImportPath, p.Error.Err)
				continue
			}
			var files []*ast.File
			for _, name := range p.GoFiles {
				f, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.SkipObjectResolution)
				if err != nil {
					t.Fatalf("GOOS=%s parsing %s: %v", goos, name, err)
				}
				files = append(files, f)
			}
			violations, err := trieViolations(fset, p.ImportPath, files, imp)
			if err != nil {
				t.Errorf("GOOS=%s %v", goos, err)
				continue
			}
			for _, v := range violations {
				t.Errorf("GOOS=%s %s", goos, v)
			}
			checked[p.ImportPath] = true
		}
	}
	for file, n := range ignored {
		if n == len(builds) {
			t.Errorf("%s is excluded from the build on linux, on darwin and on linux with the devnet tag, so no run checked it", file)
		}
	}
	for _, name := range []string{"internal/state", "internal/settlement"} {
		if !checked[executorModule+"/"+name] {
			t.Errorf("%s was not checked", name)
		}
	}
	if trieUses["VerifyProofByPath"] == 0 {
		t.Error("no use of trie.VerifyProofByPath was seen, so the check sees nothing")
	}
}

func TestTrieCheckCatchesBypasses(t *testing.T) {
	pkgs := listModule(t, runtime.GOOS, "")
	const imp = `import "` + triePkg + `"` + "\n"
	cases := []struct {
		name, src, key string
	}{
		{"function call", "package probe\n" + imp + "var F = trie.VerifyProof\n", "VerifyProof"},
		{"method call", "package probe\n" + imp + "func G(t *trie.NodeTree) error { return t.Prune(0) }\n", "NodeTree.Prune"},
		{"method value", "package probe\n" + imp + "func G(t *trie.NodeTree) func(uint64) error { return t.Prune }\n", "NodeTree.Prune"},
		{"renamed import", "package probe\nimport tr \"" + triePkg + "\"\nvar F = tr.VerifyAbsence\n", "VerifyAbsence"},
		{"dot import", "package probe\nimport . \"" + triePkg + "\"\nvar F = VerifyProof\n", "VerifyProof"},
		{"control", "package probe\n" + imp +
			"// trie.VerifyProof(\nvar P trie.Path\nvar V = trie.VerifyProofByPath\nvar R = trie.NewCompactTree().Root()\n", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "probe.go", c.src, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			got, err := trieViolations(fset, "example.invalid/probe", []*ast.File{f}, exportImporter(fset, pkgs))
			if err != nil {
				t.Fatal(err)
			}
			if c.key == "" {
				if len(got) != 0 {
					t.Fatalf("control reported %v", got)
				}
				return
			}
			for _, v := range got {
				if strings.Contains(v, "trie."+c.key) {
					return
				}
			}
			t.Fatalf("no violation names %s; got %v", c.key, got)
		})
	}
}

func TestTrieWrapperCheck(t *testing.T) {
	exec := &struct{ Path string }{executorModule}
	other := &struct{ Path string }{"example.invalid/dep"}
	pkgs := []listedPkg{
		{ImportPath: executorModule + "/a", Module: exec, Imports: []string{"example.invalid/dep/mid", triePkg}},
		{ImportPath: "example.invalid/dep/mid", Module: other, Imports: []string{"example.invalid/dep/wrap"}},
		{ImportPath: "example.invalid/dep/wrap", Module: other, Imports: []string{triePkg}},
		{ImportPath: triePkg, Module: other},
		{ImportPath: executorModule + "/b", Module: exec, Imports: []string{triePkg}},
	}
	got := trieWrapperViolations(pkgs)
	want := executorModule + "/a reaches example.invalid/dep/wrap, which imports the trie package"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("got %v, want [%s]", got, want)
	}
}
