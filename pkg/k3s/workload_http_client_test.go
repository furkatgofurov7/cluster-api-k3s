/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package k3s

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
)

func TestNewWorkloadHTTPClientConnections(t *testing.T) {
	g := NewWithT(t)

	var newConnections atomic.Int32
	var protoMajor atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protoMajor.Store(int32(r.ProtoMajor))
		_, _ = w.Write([]byte("ok"))
	}))
	// The server offers HTTP/2, the client must not use it.
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConnections.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()

	config := &rest.Config{
		Host:    server.URL,
		Timeout: 5 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}),
		},
	}

	// The requests of one client share one connection, so a step does not open a connection for each request.
	httpClient, err := newWorkloadHTTPClient(config)
	g.Expect(err).ToNot(HaveOccurred())
	for i := 0; i < 5; i++ {
		g.Expect(get(g, httpClient, server.URL)).To(Equal(1))
	}
	g.Expect(protoMajor.Load()).To(Equal(int32(1)))
	g.Expect(newConnections.Load()).To(Equal(int32(1)))

	// Another client, which is what the next step gets, does not reuse the connection of the first one.
	otherClient, err := newWorkloadHTTPClient(config)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(get(g, otherClient, server.URL)).To(Equal(1))
	g.Expect(newConnections.Load()).To(Equal(int32(2)))
}

func TestDefaultClientReusesTheConnection(t *testing.T) {
	// Guards the assumption behind newWorkloadHTTPClient: with the default client configuration the requests share one
	// connection, which is what keeps them on the same API server.
	g := NewWithT(t)

	var newConnections atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConnections.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()

	httpClient := server.Client()
	for i := 0; i < 5; i++ {
		get(g, httpClient, server.URL)
	}

	g.Expect(newConnections.Load()).To(Equal(int32(1)))
}

// get sends a GET request, drains and closes the response body, and returns the HTTP major version of the response.
func get(g *WithT, httpClient *http.Client, url string) int {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	g.Expect(err).ToNot(HaveOccurred())
	resp, err := httpClient.Do(req)
	g.Expect(err).ToNot(HaveOccurred())
	_, _ = io.Copy(io.Discard, resp.Body)
	g.Expect(resp.Body.Close()).To(Succeed())
	return resp.ProtoMajor
}

// tcpLoadBalancer forwards every new connection to the current backend, like a TCP load balancer does:
// the backend is picked when the connection is opened and the connections already open are not touched
// when the backend is replaced.
type tcpLoadBalancer struct {
	listener net.Listener
	mu       sync.Mutex
	backend  string
}

func newTCPLoadBalancer(t *testing.T, backend string) *tcpLoadBalancer {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lb := &tcpLoadBalancer{listener: listener, backend: backend}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go lb.forward(conn)
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	return lb
}

func (lb *tcpLoadBalancer) setBackend(backend string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.backend = backend
}

func (lb *tcpLoadBalancer) forward(client net.Conn) {
	lb.mu.Lock()
	backend := lb.backend
	lb.mu.Unlock()

	upstream, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", backend)
	if err != nil {
		_ = client.Close()
		return
	}
	go func() { _, _ = io.Copy(upstream, client); _ = upstream.Close() }()
	_, _ = io.Copy(client, upstream)
	_ = client.Close()
}

// TestClientsWhenTheServerStopsAnswering reproduces what happens to the pre-terminate hook of a control plane Machine:
// the API server the connection was opened to stops answering, because its etcd member was removed, but keeps the connection
// open, and the load balancer sends the new connections to the other API servers.
func TestClientsWhenTheServerStopsAnswering(t *testing.T) {
	var serverAnswers atomic.Bool
	failing := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serverAnswers.Load() {
			_, _ = w.Write([]byte("failing server"))
			return
		}
		<-r.Context().Done() // Never answers.
	}))
	failing.EnableHTTP2 = true
	failing.StartTLS()
	defer failing.Close()
	serverAnswers.Store(true)

	healthy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("healthy server"))
	}))
	healthy.EnableHTTP2 = true
	healthy.TLS = &tls.Config{Certificates: failing.TLS.Certificates, MinVersion: tls.VersionTLS12}
	healthy.StartTLS()
	defer healthy.Close()

	lb := newTCPLoadBalancer(t, failing.Listener.Addr().String())
	url := "https://" + lb.listener.Addr().String()

	caData := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: failing.Certificate().Raw})
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(caData)

	// The default client: HTTP/2 and keep alive, one connection shared by all the requests.
	defaultClient := &http.Client{
		Transport: &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}},
		Timeout:   time.Second,
	}
	workloadClient, err := newWorkloadHTTPClient(&rest.Config{Host: url, Timeout: time.Second, TLSClientConfig: rest.TLSClientConfig{CAData: caData}})
	if err != nil {
		t.Fatal(err)
	}

	body := func(c *http.Client) (string, error) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
		if err != nil {
			return "", err
		}
		resp, err := c.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		return string(b), err
	}

	// Both clients open their connection to the server that works.
	for name, c := range map[string]*http.Client{"default": defaultClient, "workload": workloadClient} {
		got, err := body(c)
		if err != nil || got != "failing server" {
			t.Fatalf("%s client: first request: %q, %v", name, got, err)
		}
	}

	// The server stops answering on the open connections, the load balancer stops sending new connections to it.
	serverAnswers.Store(false)
	lb.setBackend(healthy.Listener.Addr().String())

	t.Run("the default client stays stuck on the server that stopped answering", func(t *testing.T) {
		for i := 0; i < 3; i++ {
			if got, err := body(defaultClient); err == nil {
				t.Fatalf("attempt %d: expected a timeout, got %q", i, got)
			}
		}
	})

	t.Run("a request that times out closes its connection, the next request of the same client reaches a working server", func(t *testing.T) {
		if got, err := body(workloadClient); err == nil {
			t.Fatalf("expected a timeout, got %q", got)
		}
		got, err := body(workloadClient)
		if err != nil || got != "healthy server" {
			t.Fatalf("got %q, %v", got, err)
		}
	})

	t.Run("a new client reaches a working server", func(t *testing.T) {
		newClient, err := newWorkloadHTTPClient(&rest.Config{Host: url, Timeout: time.Second, TLSClientConfig: rest.TLSClientConfig{CAData: caData}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := body(newClient)
		if err != nil || got != "healthy server" {
			t.Fatalf("got %q, %v", got, err)
		}
	})
}
