package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/alinadelanoval/bitacora/tests/cluster"
)

func TestScenarioFiles_AllParse(t *testing.T) {
	files, err := filepath.Glob("../scenarios/*.txt")
	if err != nil || len(files) == 0 {
		t.Fatalf("escenarios: %v, %v", files, err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cluster.ParseScenario(string(b), 5, loadClient); err != nil {
			t.Errorf("%s: %v", filepath.Base(f), err)
		}
	}
}
