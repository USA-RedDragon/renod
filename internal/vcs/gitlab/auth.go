package gitlab

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	signatureHeader = "Webhook-Signature"
	idHeader        = "Webhook-Id"
	timestampHeader = "Webhook-Timestamp"
	legacyHeader    = "X-Gitlab-Token"
	eventHeader     = "X-Gitlab-Event"
	signingPrefix   = "whsec_"
	signatureV1     = "v1,"
	maxSignatures   = 8
	maxSignatureTTL = 5 * time.Minute

	// WebhookSigning requires a GitLab signing token and authenticates the raw body.
	WebhookSigning = "signing"
	// WebhookToken requires a GitLab legacy secret token and does not sign the body.
	WebhookToken = "token"
)

// WebhookOptions configures one explicitly selected authentication mode and repository filter.
type WebhookOptions struct {
	Mode   string
	Secret string
	Match  func(vcs.Repository) bool
}

// Webhook authenticates and classifies GitLab project and group webhook deliveries.
type Webhook struct {
	client  *Client
	match   func(vcs.Repository) bool
	signing bool
	key     [sha256.Size]byte
}

type messageSignature struct {
	prefix  string
	digests [maxSignatures][sha256.Size]byte
	count   int
}

// NewWebhook creates a decoder without registering a hook on the server.
func NewWebhook(client *Client, opts WebhookOptions) (*Webhook, error) {
	if client == nil || opts.Match == nil {
		return nil, errors.New("GitLab webhook requires a client and repository filter")
	}
	h := &Webhook{client: client, match: opts.Match}
	switch opts.Mode {
	case WebhookSigning:
		text, ok := strings.CutPrefix(opts.Secret, signingPrefix)
		if !ok || !decodeDigest(h.key[:], text) {
			return nil, errors.New("invalid GitLab webhook signing token")
		}
		h.signing = true
	case WebhookToken:
		if !opaqueToken(opts.Secret) {
			return nil, errors.New("invalid GitLab webhook secret token")
		}
		h.key = sha256.Sum256([]byte(opts.Secret))
	default:
		return nil, errors.New("GitLab webhook authentication mode must be signing or token")
	}
	return h, nil
}

// Preflight rejects missing, ambiguous, malformed or stale credentials before reading a body.
func (h *Webhook) Preflight(headers http.Header) (vcs.Delivery, bool) {
	d := &delivery{webhook: h, eventHeader: oneHeader(headers, eventHeader)}
	if h.signing {
		sig, ok := parseSignatures(headers, time.Now())
		if !ok {
			return nil, false
		}
		d.signature = sig
	} else {
		secret := oneHeader(headers, legacyHeader)
		if !opaqueToken(secret) || len(headers.Values(signatureHeader)) != 0 {
			return nil, false
		}
		got := sha256.Sum256([]byte(secret))
		if subtle.ConstantTimeCompare(got[:], h.key[:]) != 1 {
			return nil, false
		}
	}
	return d, true
}

func parseSignatures(headers http.Header, now time.Time) (messageSignature, bool) {
	var signed messageSignature
	id := oneHeader(headers, idHeader)
	stamp := oneHeader(headers, timestampHeader)
	if !validMessageID(id) || !fresh(stamp, now) {
		return signed, false
	}
	values := oneHeader(headers, signatureHeader)
	if len(values) > 1024 {
		return signed, false
	}
	for line := range strings.FieldsSeq(values) {
		text, ok := strings.CutPrefix(line, signatureV1)
		if !ok {
			continue
		}
		if signed.count == maxSignatures || !decodeDigest(signed.digests[signed.count][:], text) {
			return messageSignature{}, false
		}
		signed.count++
	}
	signed.prefix = id + "." + stamp + "."
	return signed, signed.count != 0
}

func oneHeader(headers http.Header, name string) string {
	values := headers.Values(name)
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func decodeDigest(dst []byte, encoded string) bool {
	if len(encoded) != base64.StdEncoding.EncodedLen(sha256.Size) || strings.ContainsAny(encoded, "\r\n") {
		return false
	}
	n, err := base64.StdEncoding.Strict().Decode(dst, []byte(encoded))
	return err == nil && n == sha256.Size
}

func validMessageID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func fresh(stamp string, now time.Time) bool {
	secs, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil || strconv.FormatInt(secs, 10) != stamp {
		return false
	}
	at := time.Unix(secs, 0)
	return !at.Before(now.Add(-maxSignatureTTL)) && !at.After(now.Add(maxSignatureTTL))
}

func (s *messageSignature) matches(key [sha256.Size]byte, body []byte) bool {
	mac := hmac.New(sha256.New, key[:])
	_, _ = io.WriteString(mac, s.prefix)
	_, _ = mac.Write(body)
	var buf [sha256.Size]byte
	expected := mac.Sum(buf[:0])
	var match int
	for i := range s.count {
		match |= subtle.ConstantTimeCompare(s.digests[i][:], expected)
	}
	return match == 1
}
