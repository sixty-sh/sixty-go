package sixty

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// What must never be on the wire.
//
// These assert against the *serialized payload*, not against the span, because
// the span is where every one of these values legitimately exists for a moment.
// The only question is what leaves the process — and the answer has to survive
// somebody later adding a field to an exemplar without thinking about it.

// flushed drives the agent and returns everything it would have sent, as text.
func flushed(t *testing.T, drive func(ctx context.Context)) string {
	t.Helper()
	var sent []string
	agent := startTest(t, func(cfg *Config) {
		cfg.SampleRate = 1 // keep every trace, so exemplars are in the payload
		cfg.Transport = func(_ context.Context, _ string, _ map[string]string, body []byte) (int, error) {
			sent = append(sent, string(body))
			return 202, nil
		}
	})

	drive(context.Background())
	agent.Flush(context.Background())

	if len(sent) == 0 {
		t.Fatal("nothing was flushed, so this test proves nothing")
	}
	// Decoding proves the payload is what the collector would parse, rather than
	// a string that happens not to contain the secret.
	var probe map[string]any
	if err := json.Unmarshal([]byte(sent[0]), &probe); err != nil {
		t.Fatalf("payload is not valid JSON: %v", err)
	}
	return strings.Join(sent, "\n")
}

func TestARawRequestPathNeverLeavesTheProcess(t *testing.T) {
	// The operation name has been a shape since this was written, but the
	// attributes travel with exemplars — so a password-reset token in a URL, or
	// an address, went out intact on any request that was sampled, slow, or
	// errored.
	const token = "SECRET-RESET-TOKEN-9f8b1c2d"
	const address = "alice@example.com"

	handler := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "ok")
	}))
	server := httptest.NewServer(handler)
	defer server.Close()

	payload := flushed(t, func(context.Context) {
		get(t, server.URL+"/reset-password/"+token)
		get(t, server.URL+"/users/"+address+"/orders")
	})

	for _, secret := range []string{token, address} {
		if strings.Contains(payload, secret) {
			t.Errorf("%q reached the wire:\n%s", secret, payload)
		}
	}
	// And the shapes did arrive, so this is not passing because nothing was sent.
	if !strings.Contains(payload, "/reset-password/") {
		t.Errorf("the templated route is missing from the payload:\n%s", payload)
	}
}

func TestAnErrorMessageNeverCarriesAValue(t *testing.T) {
	payload := flushed(t, func(ctx context.Context) {
		_, span := Start(ctx, "orders.Create")
		span.Error(errors.New(
			`insert failed: Key (email)=(alice@example.com) already exists, card 4111111111111111`))
		span.End()
	})

	for _, secret := range []string{"alice@example.com", "4111111111111111"} {
		if strings.Contains(payload, secret) {
			t.Errorf("%q reached the wire:\n%s", secret, payload)
		}
	}
}

func TestSQLTextNeverLeavesTheProcess(t *testing.T) {
	db, _ := openFake(t, 1, nil)

	payload := flushed(t, func(ctx context.Context) {
		ctx, caller := Start(ctx, "orders.Find")
		rows, err := db.QueryContext(ctx,
			"select * from users where email = 'alice@example.com' and ssn = '123-45-6789'")
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		caller.End()
	})

	for _, secret := range []string{"alice@example.com", "123-45-6789"} {
		if strings.Contains(payload, secret) {
			t.Errorf("%q reached the wire:\n%s", secret, payload)
		}
	}
}

func TestTheAPIKeyIsNotInTheBody(t *testing.T) {
	// It belongs in the Authorization header and nowhere else — not echoed into
	// the payload, and not into a warning.
	payload := flushed(t, func(ctx context.Context) {
		_, span := Start(ctx, "orders.List")
		span.End()
	})
	if strings.Contains(payload, "sixty_sk_test") {
		t.Errorf("the API key is in the payload:\n%s", payload)
	}
}
