package storage

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/option"
)

func TestReproduceChecksumMismatchSingleShot(t *testing.T) {
	ctx := context.Background()

	// 1. Setup a mock GCS Server
	// It should be slow to read the body, allowing time for mutation.
	serverReadStarted := make(chan struct{})
	mutateNow := make(chan struct{})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Printf("DEBUG: Server received request: %s %s\n", r.Method, r.URL.Path)
		
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/b/bucket/o") {
			// Single-shot upload (not resumable)
			close(serverReadStarted) // Signal that we are about to read
			<-mutateNow               // Wait for mutation to happen
			
			body, _ := io.ReadAll(r.Body)
			fmt.Printf("DEBUG: Server read %d bytes\n", len(body))
			
			// We expect the server to return the CRC of what it received.
			// GCS returns CRC32c in the response header or body.
			// The client library expects it in the response body's 'crc32c' field for JSON.
			computedCRC := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			fmt.Fprintf(w, `{"name":"obj", "bucket":"bucket", "crc32c":"%s"}`, encodeUint32(computedCRC))
			return
		}
	}))
	defer ts.Close()

	// 2. Setup Client
	client, err := NewClient(ctx, option.WithoutAuthentication(), option.WithEndpoint(ts.URL))
	if err != nil {
		t.Fatalf("Failed to create client: %v", err)
	}
	defer client.Close()

	// 3. Setup Writer with ChunkSize = 0 (Single-shot)
	bucket := client.Bucket("bucket")
	obj := bucket.Object("obj")
	wc := obj.NewWriter(ctx)
	wc.ChunkSize = 0 // Single-shot

	// 4. Create a buffer
	data := []byte("AAAA-OriginalData-AAAA")
	
	// 5. Perform the Write in a goroutine
	writeErrCh := make(chan error, 1)
	go func() {
		_, err := wc.Write(data)
		if err != nil {
			writeErrCh <- err
			return
		}
		err = wc.Close()
		writeErrCh <- err
	}()

	// 6. Wait for server to start reading, then mutate
	select {
	case <-serverReadStarted:
		fmt.Println("DEBUG: Server started reading, mutating buffer...")
		for i := range data {
			data[i] = 'B'
		}
		close(mutateNow)
	case <-time.After(2 * time.Second):
		t.Fatal("Timeout waiting for server to start reading")
	}

	// 7. Check result
	err = <-writeErrCh
	if err != nil {
		t.Logf("Upload result: %v", err)
		if strings.Contains(err.Error(), "checksum mismatch") {
			t.Log("SUCCESS: Successfully reproduced the checksum mismatch in single-shot upload!")
		} else {
			t.Errorf("Unexpected error: %v", err)
		}
	} else {
		t.Fatal("Upload succeeded, but we expected it to fail due to checksum mismatch.")
	}
}
