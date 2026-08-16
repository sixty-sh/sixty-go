package sixty

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Redaction, checked against the JavaScript implementation.
//
// Every agent sends error messages through the same redactor, and the point of
// generating these expectations from one implementation is that a port which
// redacts almost the same set is a port that leaks the difference.

func TestRedactionMatchesTheJSImplementation(t *testing.T) {
	for _, c := range fixtures(t).Messages {
		if got := normalizeMessage(c.Input); got != c.Redacted {
			t.Errorf("normalizeMessage(%.60q)\n got: %q\nwant: %q", c.Input, got, c.Redacted)
		}
	}
}

func TestAPostgresErrorDoesNotCarryAnAddress(t *testing.T) {
	// The case that made this necessary. The database writes the offending value
	// into the error, so the leak is not the application's doing and cannot be
	// fixed by asking people to write better error messages.
	const message = `duplicate key value violates unique constraint "users_email_key" ` +
		`DETAIL: Key (email)=(alice@example.com) already exists.`

	got := normalizeMessage(message)
	if strings.Contains(got, "alice@example.com") {
		t.Errorf("the address survived redaction: %s", got)
	}
	if !strings.Contains(got, "users_email_key") {
		t.Errorf("the constraint name is the half that names the bug: %s", got)
	}
}

func TestARecordedErrorIsRedactedOnTheSpan(t *testing.T) {
	// Not just the function: the path an actual failure takes.
	startTest(t)
	sink := collect(t)

	_, span := Start(context.Background(), "orders.Create")
	span.Error(errors.New(`insert failed for user alice@example.com with card 4111111111111111`))
	span.End()

	recorded := sink.byName(t, "orders.Create")
	if recorded.err == nil {
		t.Fatal("no error recorded")
	}
	for _, secret := range []string{"alice@example.com", "4111111111111111"} {
		if strings.Contains(recorded.err.Message, secret) {
			t.Errorf("%q reached the span: %s", secret, recorded.err.Message)
		}
	}
}

func TestAnEmailInAPathIsNotAnOperationName(t *testing.T) {
	// An address in a URL is both personal data and unbounded cardinality, and
	// nothing else in the templater would have caught it: no digits, under the
	// length threshold, not hex.
	if got := TemplatePath("/users/alice@example.com/orders"); strings.Contains(got, "@") {
		t.Errorf("an address survived path templating: %s", got)
	}
}
