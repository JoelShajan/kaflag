// Generate notices for the Go packages linked into the exporter.
// Run from the module root with go run ./scripts/notices.go.
package main

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

func main() {
	const format = "{{if .Standard}}Go@stdlib|{{.Root}}|{{.Dir}}{{else if not .Module.Main}}{{.Module.Path}}@{{.Module.Version}}|{{.Module.Dir}}|{{.Dir}}{{end}}"
	cmd := exec.Command("go", "list", "-deps", "-f", format, "./cmd/kaflag")
	if len(os.Args) == 3 {
		cmd.Env = append(os.Environ(), "GOOS="+os.Args[1], "GOARCH="+os.Args[2])
	}
	cmd.Stderr = os.Stderr
	output, err := cmd.Output()
	if err != nil {
		log.Fatal(err)
	}
	files := make(map[string]string)
	visited := make(map[string]bool)
	for _, line := range strings.FieldsFunc(string(output), func(r rune) bool { return r == '\n' || r == '\r' }) {
		parts := strings.Split(line, "|")
		module, root, dir := parts[0], parts[1], parts[2]
		if strings.HasPrefix(module, "Go@") {
			module = runtime.Version()
			// For vendored standard packages, go list may report the
			// module cache as Root even though Dir is under GOROOT.
			root = runtime.GOROOT()
		}
		for !visited[dir] {
			visited[dir] = true
			rel, err := filepath.Rel(root, dir)
			if err != nil || !filepath.IsLocal(rel) {
				log.Fatalf("unexpected package path for %s", module)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				log.Fatal(err)
			}
			licensed := false
			for _, entry := range entries {
				if !entry.Type().IsRegular() {
					continue
				}
				name := entry.Name()
				base, _, _ := strings.Cut(strings.ToUpper(name), ".")
				switch base {
				case "LICENSE", "LICENCE", "COPYING":
					licensed = true
				case "NOTICE", "PATENTS":
				default:
					continue
				}
				files[module+"/"+filepath.ToSlash(filepath.Join(rel, name))] = filepath.Join(dir, name)
			}
			if dir == root {
				if !licensed {
					log.Fatalf("missing license for %s", module)
				}
				break
			}
			dir = filepath.Dir(dir)
		}
	}
	var keys []string
	for key := range files {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		data, err := os.ReadFile(files[key])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("===== %s =====\n\n%s\n\n", key, strings.TrimSpace(string(data)))
	}
}
