package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"text/template"

	"github.com/google/shlex"
)

var (
	rayClusterTemplateFilename = flag.String("templ", "raycluster.yaml", "ray cluster template to use")
	inputImage                 = flag.String("image", "ray:latest", "ray image to use to create cluster")
	scriptFilename             = flag.String("script", "", "script to submit to ray cluster")
	scriptFlags                = flag.String("flags", "", "flags to pass to script")
	N                          = flag.Int("n", 10, "runs to attempt")
	leakCluster                = flag.Bool("leak", false, "leave raycluster running after completion")
	outputFile                 = flag.String("o", "results.csv", "file to write results to")
)

func main() {
	flag.Parse()
	if *scriptFilename == "" {
		fmt.Fprintf(os.Stderr, "missing required script\n")
		flag.Usage()
		os.Exit(1)
	}

	flagsAsMap, err := flagsToMap(*scriptFlags)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot record flags: %v", err)
	}
	myRow := ResultRow{
		Script:             *scriptFilename,
		NumWorkers:         5,
		MemoryGB:           256,
		CPUCount:           64,
		EphemeralStorageMB: 128000000000 / 1000000,
		MachineType:        "c3d",
		Image:              *inputImage,
		Flags:              flagsAsMap,
	}

	tmpl, err := template.ParseFiles(*rayClusterTemplateFilename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse ray cluster template %q: %v\n", *rayClusterTemplateFilename, err)
		os.Exit(1)
	}
	var clusterYaml bytes.Buffer
	if err := tmpl.Execute(&clusterYaml, map[string]string{"Image": *inputImage}); err != nil {
		fmt.Fprintf(os.Stderr, "failed to templatize ray cluster: %v\n", err)
		os.Exit(1)
	}

	// Apply the ray cluster.
	// Wait for it to be ready.
	// Set up cleanup.

	rayClusterName := "turbo-bench-cluster"
	client, err := newUnstructuredClientFromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to get client: %v\n", err)
		os.Exit(1)
	}
	if err := applyAndWait(client, clusterYaml.Bytes()); err != nil {
		fmt.Fprintf(os.Stderr, "failed to create cluster: %v\n", err)
		deleteCluster(client, clusterYaml.Bytes())
		os.Exit(1)
	}

	for i := 0; i < *N; i++ {
		//mkr raycluster-com -- ray job submit --working-dir . -- python test_preprocessor.py --sf 1000 --enable_hash_shuffle
		fmt.Printf("run %d\n", i)
		output, err := sh(fmt.Sprintf("multikuberay run %s -- ray job submit --working-dir . -- python %s %s", rayClusterName, *scriptFilename, *scriptFlags))
		if err != nil {
			fmt.Printf("%s", output)
			fmt.Fprintf(os.Stderr, "failed to run on ray: %v\n", err)
			continue
		}
		results, err := findResults(output)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to identify benchmark results: %v\n", err)
			continue
		}
		myRow.Results = results
		err = appendResultRow(*outputFile, myRow)
		if err != nil {
			fmt.Fprintf(os.Stderr, "write results: %v\n", err)
		}
	}

	if err := deleteCluster(client, clusterYaml.Bytes()); err != nil {
		fmt.Fprintf(os.Stderr, "failed to delete cluster: %v\n", err)
	}
	// templatize the input template
	// send it to kubectl
	// record the requests
	// wait for ray cluster ready
	// check the machine type of the nodes of the workers (or just one)
	// start loop
	// invoke mkr
	// parse the results
	// write to csv
	// goto loop

}

func flagsToMap(flags string) (map[string]string, error) {
	parts, err := shlex.Split(flags)
	if err != nil {
		return nil, err
	}
	result := make(map[string]string)
	for _, part := range parts {
		name, val, ok := strings.Cut(part, "=")
		if !ok {
			fmt.Fprintf(os.Stderr, "FIXME: I don't like flags with no =, like %q. I will assume this is %s=true.\n", name, name)
			val = "true"
		}
		result[strings.TrimPrefix(name, "--")] = val
	}
	return result, nil
}

func sh(c string) ([]byte, error) {
	cmd := exec.Command("/bin/sh", "-c", c)
	cmd.Env = os.Environ()
	o, err := cmd.CombinedOutput()
	return o, err
}

func findResults(in []byte) (map[string]any, error) {
	buf := bytes.NewBuffer(in)
	scanner := bufio.NewScanner(buf)
	for scanner.Scan() {
		line := scanner.Bytes()
		_, rawjson, ok := bytes.Cut(line, []byte("benchmark results: "))
		if !ok {
			continue
		}
		result := make(map[string]any)
		if err := json.Unmarshal([]byte(rawjson), &result); err != nil {
			return nil, err
		}
		return result, nil
	}
	return nil, errors.New("no benchmark results in text")
}
