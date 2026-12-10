package main

// The machine's statement of a job it served: signed
// with the Ed25519 key made at enrolment, whose public half the declaration
// carries as receipt_key. The proxy reads it, checks it, strips it and puts
// it on the receipt beside its own measures.
//
// On the wire, as the trailer X-Apiary-Receipt of the response that ends the
// job:
//
//	base64url(statement JSON) "." base64url(Ed25519 signature over those JSON bytes)
//
// both without padding. The statement is exactly
//
//	{"job_id", "request_sha256", "model", "drawer", "gpu_ms", "response_sha256", "energy_wh"}
//
// request_sha256 is over the request body as the proxy sent it (before the
// connector put the backend's model name in it); response_sha256 over the
// response body as the backend sent it. gpu_ms is the backend's time on the
// job: a chat's from the request to the reply's end, an image's the image
// host's run_s. energy_wh is the cards' energy counter across the job, null
// where the card reports none. Both are the machine's word, and say so on the
// receipt.

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

type statement struct {
	JobID          string   `json:"job_id"`
	RequestSHA256  string   `json:"request_sha256"`
	Model          string   `json:"model"`
	Drawer         string   `json:"drawer"`
	GPUms          *int64   `json:"gpu_ms"`
	ResponseSHA256 string   `json:"response_sha256"`
	EnergyWh       *float64 `json:"energy_wh"`
}

func signStatement(key ed25519.PrivateKey, st statement) string {
	data, _ := json.Marshal(st)
	sig := ed25519.Sign(key, data)
	return base64.RawURLEncoding.EncodeToString(data) + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// verifyStatement is the proxy's check, here for the tests and as its
// reference: the signature under the declared key, then the statement.
func verifyStatement(pub ed25519.PublicKey, value string) (statement, error) {
	var st statement
	a, b, ok := strings.Cut(value, ".")
	if !ok {
		return st, errors.New("not statement.signature")
	}
	data, err := base64.RawURLEncoding.DecodeString(a)
	if err != nil {
		return st, err
	}
	sig, err := base64.RawURLEncoding.DecodeString(b)
	if err != nil {
		return st, err
	}
	if !ed25519.Verify(pub, data, sig) {
		return st, errors.New("bad signature")
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	return st, dec.Decode(&st)
}
