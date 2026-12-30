package services

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestRabbitQueueFixtureRejectsMissingInputsBeforeDocker(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, root string
		secret     Secret
	}{
		{"relative", "relative", nil},
		{"provider error", t.TempDir(), func(int) (string, error) { return "", errors.New("fixture failure") }},
		{"bad identity", t.TempDir(), func(int) (string, error) { return "invalid", nil }},
		{"bad material", t.TempDir(), func(n int) (string, error) {
			if n == 8 {
				return strings.Repeat("a", 16), nil
			}
			return "unsafe\nproperty", nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Manager{Workspace: tc.root, Secret: tc.secret, Process: func(context.Context, string, []string, map[string]string, io.Writer, io.Writer) error {
				t.Fatal("started container before validating inputs")
				return nil
			}}
			if _, err := m.Start(t.Context(), []string{"rabbitqueue"}); err == nil {
				t.Fatal("missing or malformed fixture inputs accepted")
			}
		})
	}
}

func TestRabbitQueueFixtureLease(t *testing.T) {
	t.Parallel()
	var seen, removed string
	m := Manager{Workspace: t.TempDir(), Token: func() (string, error) { return "acde1234", nil }}
	m.Process = func(_ context.Context, bin string, args []string, _ map[string]string, out, _ io.Writer) error {
		switch args[0] {
		case "run":
			seen = args[slices.Index(args, "--name")+1]
			if !slices.Contains(args, "127.0.0.1::5671") || !slices.Contains(args, rabbitStreamImage) {
				return errors.New("unbounded fixture")
			}
		case "inspect":
			_, err := io.WriteString(out, "sha256:"+strings.Repeat("a", 64)+"\n")
			return err
		case "port":
			_, err := io.WriteString(out, "127.0.0.1:36528\n")
			return err
		case "exec":
			return nil
		case "rm":
			removed = args[len(args)-1]
		default:
			return errors.New("unexpected fixture command")
		}
		return nil
	}
	lease, err := m.Start(t.Context(), []string{"rabbitqueue"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := lease.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	env := lease.Environment()
	if env["RABBITQUEUE_TEST_PORT"] != "36528" || env["RABBITQUEUE_TEST_USER"] == "" || env["RABBITQUEUE_TEST_PASSWORD"] == "" || lease.Identities()["rabbitqueue"] == "" {
		t.Fatal("incomplete RabbitMQ Queue fixture")
	}
	rootPath := env["RABBITQUEUE_TEST_CA"]
	content, err := os.ReadFile(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	if block, _ := pem.Decode(content); block == nil || block.Type != "CERTIFICATE" {
		t.Fatal("missing broker CA")
	}
	stat, err := os.Stat(filepath.Join(filepath.Dir(rootPath), "server.key"))
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("unexpected key permissions")
	}
	if err := lease.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if seen == "" || removed != seen {
		t.Fatalf("owned %q, removed %q", seen, removed)
	}
}
