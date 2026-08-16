package sixty

import (
	"strings"
	"testing"
)

// Normalization, checked against the JavaScript implementation.
//
// This is not a style preference. The collector derives an operation's identity
// from the normalized statement the agent sends it, so a Go service and a Node
// service issuing the same query must produce the same string or the same query
// becomes two operations, each with half the history and neither comparable
// across a deploy.

func TestNormalizationMatchesTheJSNormalizer(t *testing.T) {
	for _, c := range fixtures(t).SQL {
		if got := NormalizeSQL(c.Input); got != c.Normalized {
			t.Errorf("normalize(%.40q)\n got: %s\nwant: %s", c.Input, got, c.Normalized)
		}
	}
}

func TestOperationNamesMatchTheJSNormalizer(t *testing.T) {
	for _, c := range fixtures(t).SQL {
		if got := SQLOperationName(c.Normalized); got != c.Name {
			t.Errorf("name(%.40q) = %s, want %s", c.Normalized, got, c.Name)
		}
	}
}

func TestPathTemplatingMatchesTheJSImplementation(t *testing.T) {
	for _, c := range fixtures(t).Routes {
		if got := TemplatePath(c.Input); got != c.Templated {
			t.Errorf("template(%q) = %q, want %q", c.Input, got, c.Templated)
		}
	}
}

func TestNoLiteralSurvivesNormalization(t *testing.T) {
	// The security boundary: nothing a user typed may leave the process.
	got := NormalizeSQL(
		"select * from users where email = 'alice@example.com' " +
			"and ssn = '123-45-6789' and age > 41 -- alice@example.com")
	for _, secret := range []string{"alice", "123-45", "41"} {
		if strings.Contains(got, secret) {
			t.Errorf("normalized statement still contains %q: %s", secret, got)
		}
	}
}

func TestPlaceholderStylesAgreeAcrossDrivers(t *testing.T) {
	// lib/pq and pgx write $1, as node-postgres does. A driver bound with ?
	// — MySQL style, and what several query builders emit — already writes the
	// symbol the others reduce to. Both must describe one operation.
	dollar := NormalizeSQL("select * from orders where user_id = $1 and status = $2")
	question := NormalizeSQL("select * from orders where user_id = ? and status = ?")
	if dollar != question {
		t.Errorf("placeholder styles disagree:\n  $n: %s\n   ?: %s", dollar, question)
	}
}

func TestIdentityIsStableAcrossParameterValues(t *testing.T) {
	a := NormalizeSQL("select * from orders where id = 1")
	b := NormalizeSQL("select * from orders where id = 99999")
	if a != b {
		t.Errorf("two values of one query produced two operations:\n%s\n%s", a, b)
	}
}

func TestBatchSizeDoesNotFragmentIdentity(t *testing.T) {
	a := NormalizeSQL("select * from orders where id in (1, 2, 3)")
	b := NormalizeSQL("select * from orders where id in (1, 2, 3, 4, 5, 6, 7)")
	if a != b {
		t.Errorf("batch size fragmented identity:\n%s\n%s", a, b)
	}
}

func TestIdentifiersAreKeptBecauseTheyAreSchema(t *testing.T) {
	if got := NormalizeSQL(`select "userId" from "Orders"`); !strings.Contains(got, `"userId"`) {
		t.Errorf("quoted identifiers must survive: %s", got)
	}
}

func TestNormalizationNeverPanicsOnGarbage(t *testing.T) {
	for _, garbage := range []string{"", "'", "$$", `select "`, "/*", "select 'unterminated", "$"} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("panicked on %q: %v", garbage, r)
				}
			}()
			NormalizeSQL(garbage)
		}()
	}
}

func TestTheShapeIsDerivedOncePerStatement(t *testing.T) {
	// Normalization is a character-by-character lexer; running it per execution
	// of a statement whose shape cannot have changed is the single most
	// expensive thing this agent could do per query.
	resetDescribeCache()
	const sql = "select * from orders where user_id = $1"
	first := describeSQL(sql)
	for i := 0; i < 500; i++ {
		describeSQL(sql)
	}
	if n := describeCacheSize(); n != 1 {
		t.Errorf("cache holds %d shapes for one statement", n)
	}
	if first.key != "db\x01select * from orders where user_id = ?" {
		t.Errorf("unexpected aggregator key: %q", first.key)
	}
}

func TestTheShapeCacheIsBounded(t *testing.T) {
	// An application that builds SQL by concatenation must not be able to grow
	// this without limit.
	resetDescribeCache()
	for i := 0; i < describeCacheMax*2; i++ {
		describeSQL("select * from t where id = " + string(rune('a'+i%26)) + string(rune(i)))
	}
	if n := describeCacheSize(); n > describeCacheMax {
		t.Errorf("cache grew to %d, past its ceiling of %d", n, describeCacheMax)
	}
}
