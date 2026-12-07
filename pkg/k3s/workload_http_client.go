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
	"net"
	"net/http"
	"time"

	"github.com/pkg/errors"
	"k8s.io/client-go/rest"
)

// workloadConnectionIdleTimeout is how long the connection to the workload cluster stays open after the last request.
const workloadConnectionIdleTimeout = 10 * time.Second

// newWorkloadHTTPClient returns an HTTP client with its own HTTP/1.1 connection, reused by the requests of one
// reconcile step and closed shortly after. It must not be stored.
//
// client-go shares one HTTP/2 connection per configuration for as long as the process runs, so the requests stay on
// the API server the load balancer picked when it was opened. If that server stops answering but keeps the connection
// open, for example after the pre-terminate hook removed its etcd member, every request fails and the load balancer
// is never asked again.
func newWorkloadHTTPClient(config *rest.Config) (*http.Client, error) {
	tlsConfig, err := rest.TLSConfigFor(config)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build the TLS configuration")
	}
	if tlsConfig != nil {
		// Only HTTP/1.1: with it a request that times out closes its connection, with HTTP/2 only the stream is reset
		// and the connection stays open.
		tlsConfig.NextProtos = []string{"http/1.1"}
	}

	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
		TLSClientConfig:     tlsConfig,
		TLSHandshakeTimeout: 10 * time.Second,
		// Closes the connection when the step is over, nobody closes it explicitly.
		IdleConnTimeout:     workloadConnectionIdleTimeout,
		MaxIdleConnsPerHost: 4,
	}

	roundTripper, err := rest.HTTPWrappersForConfig(config, transport)
	if err != nil {
		return nil, errors.Wrap(err, "failed to wrap the transport")
	}

	return &http.Client{Transport: roundTripper, Timeout: config.Timeout}, nil
}
