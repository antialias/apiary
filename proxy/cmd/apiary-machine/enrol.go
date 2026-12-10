package main

// enrol: the device flow, as the bash client's `apiary enrol` runs it, with
// kind "machine". The proxy relays start and wait to Scry and passes
// unknown fields on, so kind reaches Scry's start as it is.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var deviceNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
var deviceCodeRe = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,256}$`)

type startReply struct {
	DeviceCode      string `json:"device_code"`
	UserCode        string `json:"user_code"`
	VerificationURI string `json:"verification_uri"`
	ExpiresIn       int    `json:"expires_in"`
}

// enrolment is one run of the device flow.
type enrolment struct {
	dir    string
	proxy  string
	name   string
	out    io.Writer
	client *http.Client
	pause  time.Duration // between answers that are not holds
	now    func() time.Time
}

func (e *enrolment) post(ctx context.Context, op string, body any, timeout time.Duration) (int, []byte, error) {
	data, _ := json.Marshal(body)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.proxy+"/_switch/device/"+op, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent())
	resp, err := e.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, got, err
}

func (e *enrolment) run(ctx context.Context) error {
	if !deviceNameRe.MatchString(e.name) {
		return fmt.Errorf("the name %q must match ^[A-Za-z0-9._-]{1,64}$", e.name)
	}
	relay := e.proxy + "/_switch/device"
	code, body, err := e.post(ctx, "start", map[string]string{"name": e.name, "kind": "machine"}, 30*time.Second)
	if err != nil {
		return fmt.Errorf("no answer from %s/start: is %s reachable from here? (%v)", relay, e.proxy, err)
	}
	switch code {
	case http.StatusOK:
	case http.StatusBadRequest:
		return fmt.Errorf("Apiary refused the name %q", e.name)
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		return fmt.Errorf("%s/start is not served: this proxy does not relay enrolment", relay)
	case http.StatusTooManyRequests:
		return errors.New("too many sign-ins in flight: wait a minute and enrol again")
	case http.StatusServiceUnavailable:
		return errors.New("the proxy can't reach Apiary's sign-in right now (503): try again shortly")
	default:
		return fmt.Errorf("POST %s/start returned HTTP %d", relay, code)
	}
	var st startReply
	if err := json.Unmarshal(body, &st); err != nil || st.DeviceCode == "" || st.UserCode == "" {
		return errors.New("the proxy's start answer carried no device code")
	}
	if !deviceCodeRe.MatchString(st.DeviceCode) {
		return errors.New("the proxy's start answer carried a malformed device code")
	}
	verify := clean(st.VerificationURI)
	if verify == "" {
		verify = "https://apiary.wtf/devices"
	}
	expires := st.ExpiresIn
	if expires <= 0 {
		expires = 600
	}
	fmt.Fprintf(e.out, "Approve machine %q from a browser where you are signed in to Apiary:\n\n  open   %s\n  enter  %s\n\nWaiting for approval; the code expires in %d minutes. Ctrl-C to stop.\n",
		e.name, verify, clean(st.UserCode), expires/60)

	deadline := e.now().Add(time.Duration(expires+60) * time.Second)
	var got refreshReply
	for {
		if e.now().After(deadline) {
			return errors.New("the code expired before it was approved: enrol again")
		}
		// Each wait is held by the relay until approval or about 55 s.
		code, body, err := e.post(ctx, "wait", map[string]string{"device_code": st.DeviceCode}, 75*time.Second)
		if ctx.Err() != nil {
			return errors.New("enrol cancelled: nothing was written")
		}
		if err != nil || code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
			if err != nil {
				fmt.Fprintf(e.out, "no answer from the proxy; retrying in %s\n", e.pause)
			} else {
				fmt.Fprintf(e.out, "the proxy is busy or sign-in is unreachable (HTTP %d); retrying in %s\n", code, e.pause)
			}
			select {
			case <-ctx.Done():
				return errors.New("enrol cancelled: nothing was written")
			case <-time.After(e.pause):
			}
			continue
		}
		if code != http.StatusOK {
			return fmt.Errorf("POST %s/wait returned HTTP %d", relay, code)
		}
		got = refreshReply{}
		if err := json.Unmarshal(body, &got); err != nil {
			return errors.New("the proxy answered with an unexpected body")
		}
		switch got.Status {
		case "pending":
			continue
		case "approved":
		case "denied":
			return errors.New("the request was denied: nothing was written")
		case "expired":
			return errors.New("the code expired before it was approved: enrol again")
		case "invalid":
			return errors.New("the code is not known any more (already used?): enrol again")
		default:
			return errors.New("the proxy answered with an unexpected status")
		}
		break
	}
	if got.Refresh == "" || got.Access == "" || got.AccessExp == 0 {
		return errors.New("the approval carried no usable credentials: enrol again")
	}

	cl := tokenClaims(got.Access)
	name := got.Name
	if name == "" {
		name = e.name
	}
	cred := Credential{
		DeviceID: got.DeviceID, Name: name, Tenant: cl.Mem, Kind: cl.Kind,
		Refresh: got.Refresh, RefreshExp: got.RefreshExp,
		Access: got.Access, AccessExp: got.AccessExp, RefreshedAt: e.now().Unix(),
	}
	if err := ensureDir(e.dir); err != nil {
		return err
	}
	// Under refresh.lock: no refresh of the old credential is half done
	// when the new one lands.
	lock, err := lockFileCtx(ctx, filepath.Join(e.dir, "refresh.lock"))
	if err != nil {
		return fmt.Errorf("refresh lock: %w", err)
	}
	defer lock.unlock()
	if err := writeJSON(credPath(e.dir), cred); err != nil {
		return fmt.Errorf("could not store the sign-in under %s: %w", e.dir, err)
	}
	// A new receipt key for every enrolment: its public half travels in the
	// declaration, so the proxy learns it with the machine.
	if err := newReceiptKey(e.dir); err != nil {
		return fmt.Errorf("could not make the receipt key: %w", err)
	}
	member := cred.Tenant
	if member == "" {
		member = "your Apiary"
	}
	fmt.Fprintf(e.out, "enrolled: %s (%s) in %s\n", cred.Name, cred.DeviceID, member)
	if cl.Kind != "machine" {
		fmt.Fprintln(e.out, "note: Apiary signed this device in as a client, not a machine; the proxy attaches machines only, so it will refuse it until Apiary's sign-in mints machine tokens")
	}
	return nil
}

// clean keeps a string from the network printable: no control characters, at
// most 200 characters.
func clean(s string) string {
	var b []rune
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b = append(b, r)
		if len(b) == 200 {
			break
		}
	}
	return string(b)
}

func receiptKeyPath(dir string) string { return filepath.Join(dir, "receipt.key") }

func newReceiptKey(dir string) error {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return err
	}
	return writeAtomic(receiptKeyPath(dir), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func loadReceiptKey(dir string) (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(receiptKeyPath(dir))
	if err != nil {
		return nil, fmt.Errorf("no receipt key (%v): enrol again", err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("the receipt key is not PEM: enrol again")
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("the receipt key does not parse (%v): enrol again", err)
	}
	priv, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("the receipt key is not Ed25519: enrol again")
	}
	return priv, nil
}

// publicKeyText is the receipt key's public half as the declaration carries
// it: the raw 32 bytes, base64url without padding.
func publicKeyText(priv ed25519.PrivateKey) string {
	return base64.RawURLEncoding.EncodeToString(priv.Public().(ed25519.PublicKey))
}
