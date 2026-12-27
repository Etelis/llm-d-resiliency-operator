// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package pin authenticates a short-lived decode pin at the picker and gate.
package pin

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/netip"
	"strings"
	"time"
)

const (
	Header         = "x-iro-proof"
	NonceHeader    = "x-iro-nonce"
	RevisionHeader = "x-llm-d-disagg-revision"
	AddressHeader  = "x-llm-d-pin-host-port"
)

type Proof struct {
	Boot     string
	Address  string
	UID      string
	Route    string
	Template string
	Revision string
	Model    string
	Nonce    string
	Issued   int64
}

func Payload(model string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"model": model, "prompt": "ping", "temperature": 0, "max_tokens": 8, "ignore_eos": true,
	})
}

func (p *Proof) Candidate() bool {
	return strings.HasPrefix(p.Route, "probe/")
}

func signature(key, message string) []byte {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte("iro-decode-v1\n" + message))
	return mac.Sum(nil)
}

func (p *Proof) Sign(key string) string {
	data, err := json.Marshal(p)
	if key == "" || err != nil {
		return ""
	}
	message := base64.RawURLEncoding.EncodeToString(data)
	return message + "." + base64.RawURLEncoding.EncodeToString(signature(key, message))
}

func Verify(key, token string, now time.Time) (*Proof, bool) {
	message, tag, ok := strings.Cut(token, ".")
	if !ok || key == "" || len(token) > 4096 {
		return nil, false
	}
	sig, err := base64.RawURLEncoding.DecodeString(tag)
	if err != nil || !hmac.Equal(signature(key, message), sig) {
		return nil, false
	}
	data, err := base64.RawURLEncoding.DecodeString(message)
	var proof Proof
	if err != nil || json.Unmarshal(data, &proof) != nil || proof.Nonce == "" || proof.Boot == "" || proof.Revision == "" ||
		proof.Template == "" || proof.Model == "" || proof.UID == "" || proof.Issued < now.Unix()-30 || proof.Issued > now.Unix()+5 {
		return nil, false
	}
	address, err := netip.ParseAddrPort(proof.Address)
	parts := strings.Split(proof.Route, "/")
	if err != nil || !address.Addr().IsGlobalUnicast() || address.Port() == 0 ||
		len(parts) != 4 || parts[0] != "open" && parts[0] != "probe" || parts[1] == "" || parts[2] == "" || parts[3] != proof.UID {
		return nil, false
	}
	return &proof, true
}
