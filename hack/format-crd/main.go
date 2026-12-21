// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Command format-crd indents controller-gen sequences with the repository's YAML style.
package main

import (
	"log"
	"os"

	"go.yaml.in/yaml/v3"
)

func main() {
	var doc yaml.Node
	if err := yaml.NewDecoder(os.Stdin).Decode(&doc); err != nil {
		log.Fatal(err)
	}
	encoder := yaml.NewEncoder(os.Stdout)
	encoder.SetIndent(2)
	if err := encoder.Encode(&doc); err != nil {
		log.Fatal(err)
	}
	if err := encoder.Close(); err != nil {
		log.Fatal(err)
	}
}
