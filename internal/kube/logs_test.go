package kube

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestFollowStreamsHaveNoClientTimeoutAndOmitAZeroSince(t *testing.T) {
	asked := make(chan string, 1)
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		asked <- request.URL.String()
		writer.(http.Flusher).Flush()
		_, _ = writer.Write([]byte("2026-12-13T10:00:00Z one\n"))
		writer.(http.Flusher).Flush()
		<-request.Context().Done() // a follow stream stays open
	})
	client.AllowLogs([]string{"shop"})
	streamContext, cancel := context.WithCancel(t.Context())
	body, err := client.Logs(streamContext, LogRequest{Namespace: "shop", Pod: "pay-1", Container: "app", Follow: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-asked; got != "/api/v1/namespaces/shop/pods/pay-1/log?container=app&follow=true&timestamps=true" {
		t.Errorf("got %s", got)
	}
	buffer := make([]byte, 64)
	read := 0
	for read < 4 {
		count, err := body.Read(buffer[read:])
		if err != nil {
			t.Fatalf("read %q %v", buffer[:read], err)
		}
		read += count
	}
	if !strings.HasPrefix(string(buffer[:read]), "2026") {
		t.Fatalf("read %q", buffer[:read])
	}
	// Only the context ends a follow stream.
	ended := make(chan struct{})
	go func() { _, _ = io.ReadAll(body); close(ended) }()
	cancel()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Error("a cancelled stream kept reading")
	}
	_ = body.Close()
}

func TestSecurityInvalidLogRequestsAreRefusedBeforeAnyCall(t *testing.T) {
	called := false
	client, _ := newTestClient(t, 10, func(http.ResponseWriter, *http.Request) { called = true })
	client.AllowLogs([]string{"shop"})
	for _, request := range []LogRequest{
		{Namespace: "shop", Pod: "../secrets", Container: "app"},
		{Namespace: "shop", Pod: "pay", Container: "app?x=1"},
		{Namespace: "shop", Pod: "pay", Container: "app", Follow: true, Previous: true},
		{Namespace: "shop", Pod: "pay", Container: "app", MaxBytes: -1},
	} {
		if _, err := client.Logs(t.Context(), request); err == nil || err.Error() != "kubernetes pods/log: invalid_request" {
			t.Errorf("%+v: got %v", request, err)
		}
	}
	if called {
		t.Error("an invalid request reached the API server")
	}
}

func TestServerVersion(t *testing.T) {
	answers := map[string]string{
		`{"major":"1","minor":"28+","gitVersion":"v1.28.3"}`: "1.28",
		`{"major":"1","minor":"31"}`:                         "1.31",
		`{"major":"","minor":"31"}`:                          "invalid",
		`{"major":"1","minor":"99999"}`:                      "invalid",
		`not json`:                                           "invalid",
	}
	for answer, want := range answers {
		client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path != "/version" {
				t.Errorf("asked %s", request.URL.Path)
			}
			_, _ = writer.Write([]byte(answer))
		})
		major, minor, err := client.ServerVersion(t.Context())
		got := "invalid"
		if err == nil {
			got = strconv.Itoa(major) + "." + strconv.Itoa(minor)
		} else if err.Error() != "kubernetes version: invalid_response" {
			t.Errorf("%s: error carries %v", answer, err)
		}
		if got != want {
			t.Errorf("%s: got %s, want %s", answer, got, want)
		}
	}
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, "SENTINEL", http.StatusForbidden)
	})
	if _, _, err := client.ServerVersion(t.Context()); err == nil || strings.Contains(err.Error(), "SENTINEL") {
		t.Errorf("got %v", err)
	}
}
