package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
)

type ResultRow struct {
	Script             string
	NumWorkers         int
	MemoryGB           int
	CPUCount           int
	EphemeralStorageMB int
	MachineType        string
	Image              string
	Flags              map[string]string `json:"-"`
	Results            map[string]any    `json:"-"`
}

func flatten(in ResultRow) (rownames []string, values []string, err error) {
	var buf bytes.Buffer
	if err = json.NewEncoder(&buf).Encode(in); err != nil {
		return
	}

	var m map[string]any
	if err = json.NewDecoder(&buf).Decode(&m); err != nil {
		return
	}

	for _, key := range slices.Sorted(maps.Keys(m)) {
		rownames = append(rownames, key)
		values = append(values, fmt.Sprintf("%v", m[key]))
	}

	for _, key := range slices.Sorted(maps.Keys(in.Flags)) {
		rownames = append(rownames, key)
		values = append(values, fmt.Sprintf("%v", in.Flags[key]))
	}

	for _, key := range slices.Sorted(maps.Keys(in.Results)) {
		rownames = append(rownames, key)
		values = append(values, fmt.Sprintf("%v", in.Results[key]))
	}

	return
}

func appendResultRow(fname string, row ResultRow) error {
	colNames, vals, err := flatten(row)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(fname, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return initResultFile(fname, colNames, vals)
	}
	defer f.Close()

	// FIXME: validate the first line matches what we expect. If not, the
	// resulting data could be garbage.

	writer := csv.NewWriter(f)
	_ = writer.Write(vals)
	writer.Flush()
	return nil

}

func initResultFile(fname string, colNames []string, vals []string) error {
	f, err := os.Create(fname)
	if err != nil {
		return fmt.Errorf("create file: %w", err)
	}
	defer f.Close()
	writer := csv.NewWriter(f)
	_ = writer.Write(colNames)
	_ = writer.Write(vals)
	writer.Flush()
	return nil
}
