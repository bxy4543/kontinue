package config

import (
	"bytes"
	"flag"
	"strings"
	"testing"
)

func TestEnvFlagPrecedenceAndHelpRedaction(t *testing.T) {
	t.Setenv("REDIS_URL", "fixture-secret")
	f := flag.NewFlagSet("fixture", flag.ContinueOnError)
	v := RedisURL(f)
	if *v != "fixture-secret" {
		t.Fatal("URL did not take precedence")
	}
	var help bytes.Buffer
	f.SetOutput(&help)
	f.PrintDefaults()
	if strings.Contains(help.String(), *v) {
		t.Fatal("help disclosed the environment default")
	}
	if err := f.Parse([]string{"-redis-url="}); err != nil || *v != "" {
		t.Fatal("explicit flag did not override environment")
	}
}
