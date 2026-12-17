package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	server := flag.String("server", "http://127.0.0.1:8080", "workflowd URL")
	file := flag.String("file", "", "workflow JSON file")
	flag.Parse()
	if *file == "" {
		fmt.Fprintln(os.Stderr, "-file is required")
		os.Exit(2)
	}
	b, err := os.ReadFile(*file)
	if err != nil {
		panic(err)
	}
	var req map[string]any
	if err = json.Unmarshal(b, &req); err != nil {
		panic(err)
	}
	body, _ := json.Marshal(map[string]any{"definition": req, "idempotency_key": "wfctl-" + *file})
	reqHTTP, err := http.NewRequest(http.MethodPost, *server+"/v1/workflows", bytes.NewReader(body))
	if err != nil {
		panic(err)
	}
	reqHTTP.Header.Set("Content-Type", "application/json")
	if token := os.Getenv("WORKFLOW_API_TOKEN"); token != "" {
		reqHTTP.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(reqHTTP)
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	fmt.Printf("%s\n", out)
	if resp.StatusCode >= 300 {
		os.Exit(1)
	}
}
