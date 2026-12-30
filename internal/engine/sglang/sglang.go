// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package sglang follows native rank recovery in SGLang.
package sglang

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

const (
	engineName  = "sglang"
	maxInFlight = 32
	// The status reply carries every server argument once per answering scheduler.
	maxReply = 16 << 20
	// rereadDelay spaces attempts to read a layout that did not arrive.
	rereadDelay = time.Minute
	maxReadings = 1024
)

var errUnsupported = errors.New("unsupported recovery request")

type Options struct {
	APIKeyFile string
	HTTPS      bool
	CAFile     string
	APIPort    int
	Timeout    time.Duration
}

func (options *Options) BindFlags(flags *flag.FlagSet) {
	flags.StringVar(&options.APIKeyFile, "sglang-api-key-file", "", "file containing the SGLang API key")
	flags.BoolVar(&options.HTTPS, "sglang-https", false, "use HTTPS for requests to the SGLang API server")
	flags.StringVar(&options.CAFile, "sglang-ca-file", "",
		"PEM CA bundle to trust in addition to system roots; requires --sglang-https")
	flags.IntVar(&options.APIPort, "sglang-api-port", 30000, "HTTP port of every SGLang node")
	flags.DurationVar(&options.Timeout, "sglang-timeout", 5*time.Second, "timeout of one SGLang request")
}

func (options *Options) apiKey() (string, error) {
	if options.APIKeyFile == "" {
		return "", nil
	}
	data, err := os.ReadFile(options.APIKeyFile)
	if err != nil {
		return "", fmt.Errorf("read SGLang API key: %w", err)
	}
	key := strings.TrimSpace(string(data))
	if key == "" || strings.ContainsAny(key, "\r\n") {
		return "", errors.New("SGLang API key must be a nonempty single line")
	}
	return key, nil
}

func (options *Options) transport() (*http.Transport, error) {
	defaults, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("default HTTP transport has an unexpected type")
	}
	transport := defaults.Clone()
	transport.Proxy = nil
	transport.DisableKeepAlives = true
	if options.CAFile == "" {
		return transport, nil
	}
	if !options.HTTPS {
		return nil, errors.New("--sglang-ca-file requires --sglang-https")
	}
	data, err := os.ReadFile(options.CAFile)
	if err != nil {
		return nil, fmt.Errorf("read SGLang CA bundle: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("load system CA roots: %w", err)
	}
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("SGLang CA bundle contains no certificates")
	}
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return transport, nil
}

// Runtime follows one enrolled replica. The first Pod serves the API for every
// data parallel rank and the other Pods only run ranks.
type Runtime struct {
	options Options
	apiKey  string
	client  *http.Client
	enabled bool
	slots   chan struct{}

	mu       sync.Mutex
	readings map[types.UID]reading
}

func NewRuntime(opts *Options, enabled bool, guard func(http.RoundTripper) http.RoundTripper) (*Runtime, error) {
	if opts == nil || enabled && guard == nil {
		return nil, errUnsupported
	}
	if opts.Timeout <= 0 || opts.APIPort < 1 || opts.APIPort > 65535 {
		return nil, errors.New("invalid --sglang-* flags")
	}
	key, err := opts.apiKey()
	if err != nil {
		return nil, err
	}
	transport, err := opts.transport()
	if err != nil {
		return nil, err
	}
	client := &http.Client{
		Transport: transport, Timeout: opts.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if guard != nil {
		client.Transport = guard(transport)
	}
	return &Runtime{
		options: *opts, apiKey: key, client: client, enabled: enabled, slots: make(chan struct{}, maxInFlight),
		readings: map[types.UID]reading{},
	}, nil
}

func (driver *Runtime) leaderURL(ip, path string) string {
	if driver.options.HTTPS {
		return "https://" + driver.address(ip) + path
	}
	return "http://" + driver.address(ip) + path
}

// workerURL names the health server of a node without the API server, which
// SGLang serves over plain HTTP even when the API server uses TLS.
func (driver *Runtime) workerURL(ip string) string { return "http://" + driver.address(ip) + "/health" }

func (driver *Runtime) address(ip string) string {
	return net.JoinHostPort(ip, strconv.Itoa(driver.options.APIPort))
}

//nolint:gocritic // Callers need the body, the status code and the error.
func (driver *Runtime) call(ctx context.Context, method, url string, trusted bool, payload any) ([]byte, int, error) {
	select {
	case driver.slots <- struct{}{}:
		defer func() { <-driver.slots }()
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
	var body io.Reader = http.NoBody
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, 0, err
		}
		body = bytes.NewReader(data)
	}
	request, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, 0, err
	}
	if trusted && driver.apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+driver.apiKey)
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := driver.client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxReply+1))
	if len(data) > maxReply {
		return nil, response.StatusCode, errors.New("oversized engine response")
	}
	return data, response.StatusCode, err
}
