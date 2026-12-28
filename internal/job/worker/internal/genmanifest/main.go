package main

import (
	"errors"
	"log"
	"os"
	"strings"
)

func main() {
	if err := generate(); err != nil {
		log.Fatal(err)
	}
}

func generate() error {
	const manifest = "../../../job.example.yaml"
	const begin = "            # Generated from internal/job/worker/renovate-worker.cjs; run go generate ./internal/job/worker.\n"
	const end = "            # End generated Renovate wrapper.\n"

	source, err := os.ReadFile("renovate-worker.cjs")
	if err != nil {
		return err
	}
	data, err := os.ReadFile(manifest)
	if err != nil {
		return err
	}
	prefix, body, haveBegin := strings.Cut(string(data), begin)
	_, suffix, haveEnd := strings.Cut(body, end)
	if !haveBegin || !haveEnd {
		return errors.New("generated wrapper markers missing in job.example.yaml")
	}

	var output strings.Builder
	output.WriteString(prefix)
	output.WriteString(begin)
	output.WriteString("            - |\n")
	for line := range strings.Lines(string(source)) {
		if line != "\n" {
			output.WriteString("              ")
		}
		output.WriteString(line)
	}
	output.WriteString(end)
	output.WriteString(suffix)
	if output.String() == string(data) {
		return nil
	}
	return os.WriteFile(manifest, []byte(output.String()), 0o600)
}
