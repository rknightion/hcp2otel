package fixture

import (
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"
)

// SignatureHeader is the HTTP header carrying the HMAC-SHA512 webhook signature.
const SignatureHeader = "X-TFE-Notification-Signature"

// WebhookDelivery records a webhook POST received by the fixture test receiver.
type WebhookDelivery struct {
	SignatureValid bool
	Signature      string
	Body           []byte
	ReceivedAt     time.Time
}

// SignWebhookPayload returns the lowercase hex-encoded HMAC-SHA512 signature for body.
func SignWebhookPayload(secret string, body []byte) string {
	mac := hmac.New(sha512.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyWebhookSignature validates X-TFE-Notification-Signature in constant time.
func VerifyWebhookSignature(secret string, body []byte, signature string) bool {
	if secret == "" || signature == "" {
		return false
	}
	gotMAC, err := hex.DecodeString(strings.TrimSpace(signature))
	if err != nil {
		return false
	}
	mac := hmac.New(sha512.New, []byte(secret))
	mac.Write(body)
	expectedMAC := mac.Sum(nil)
	return hmac.Equal(gotMAC, expectedMAC)
}

// LoadWebhookFixture reads a named synthetic webhook payload from testdata/webhooks/<name>.json.
func LoadWebhookFixture(name string) ([]byte, error) {
	clean := strings.TrimSuffix(path.Base(name), ".json")
	if clean == "" || clean == "." || clean == "/" {
		return nil, fmt.Errorf("invalid webhook fixture name %q", name)
	}
	raw, err := testdataFS.ReadFile("testdata/webhooks/" + clean + ".json")
	if err != nil {
		return nil, fmt.Errorf("read webhook fixture %q: %w", clean, err)
	}
	return raw, nil
}

// NewSignedWebhookRequest constructs a POST request with Content-Type and X-TFE-Notification-Signature.
func NewSignedWebhookRequest(targetURL, secret string, body []byte) (*http.Request, error) {
	req, err := http.NewRequest(http.MethodPost, targetURL, strings.NewReader(string(body)))
	if err != nil {
		return nil, fmt.Errorf("create webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if secret != "" {
		req.Header.Set(SignatureHeader, SignWebhookPayload(secret, body))
	}
	return req, nil
}

type webhookInbox struct {
	mu         sync.Mutex
	deliveries []WebhookDelivery
}

func (i *webhookInbox) add(d WebhookDelivery) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.deliveries = append(i.deliveries, d)
}

func (i *webhookInbox) list() []WebhookDelivery {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := make([]WebhookDelivery, len(i.deliveries))
	copy(out, i.deliveries)
	return out
}

func (s *Server) handleWebhookReceiver(w http.ResponseWriter, r *http.Request) int {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSONAPIError(w, http.StatusBadRequest, "Bad Request", "Failed to read webhook body")
		return http.StatusBadRequest
	}
	sig := r.Header.Get(SignatureHeader)
	valid := true
	if s.webhookSecret != "" {
		valid = VerifyWebhookSignature(s.webhookSecret, body, sig)
	}
	s.webhooks.add(WebhookDelivery{
		SignatureValid: valid,
		Signature:      sig,
		Body:           body,
		ReceivedAt:     s.clock.Now().UTC(),
	})
	if !valid {
		writeJSONAPIError(w, http.StatusUnauthorized, "Unauthorized", "Missing or invalid X-TFE-Notification-Signature")
		return http.StatusUnauthorized
	}
	writeJSON(w, http.StatusAccepted, "application/json", map[string]any{
		"status": "accepted",
	})
	return http.StatusAccepted
}
