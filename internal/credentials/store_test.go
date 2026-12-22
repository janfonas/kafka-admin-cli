package credentials

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/zalando/go-keyring"
)

func isolateStore(t *testing.T) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	keyring.MockInit()
	t.Cleanup(keyring.MockInit)
}

func TestProfileLifecycle(t *testing.T) {
	for _, name := range []string{"", "custom-review-profile"} {
		t.Run(name, func(t *testing.T) {
			isolateStore(t)
			wantName := name
			if wantName == "" {
				wantName = "default"
			}
			want := Profile{
				Brokers: "unused.invalid:9093", Username: "test-user", Password: "synthetic",
				SASLMechanism: "PLAIN", CACertPath: "/synthetic/ca.pem", Insecure: true,
			}
			if err := Store(name, &want); err != nil {
				t.Fatal(err)
			}
			want.Password = "replacement"
			if err := Store(name, &want); err != nil {
				t.Fatal(err)
			}
			got, err := Load(wantName)
			if err != nil || *got != want {
				t.Fatalf("stored profile did not round-trip after replacement: %v", err)
			}
			tracked, err := getTrackedProfiles()
			if err != nil || len(tracked) != 1 || tracked[0] != wantName {
				t.Fatalf("expected one tracked profile, got %v, %v", tracked, err)
			}
			if err := SetActiveProfile(name); err != nil {
				t.Fatal(err)
			}
			listed, err := List()
			if err != nil || len(listed) != 1 || listed[0].Name != wantName || !listed[0].IsActive {
				t.Fatalf("active profile not listed exactly once: %v, %v", listed, err)
			}
			if listed[0].Brokers != want.Brokers || listed[0].Username != want.Username || listed[0].SASLMechanism != want.SASLMechanism {
				t.Fatal("listed profile does not match stored connection metadata")
			}
			if err := Delete(name); err != nil {
				t.Fatal(err)
			}
			if Exists(name) || GetActiveProfile() != "default" {
				t.Fatal("deleted profile remains available or active")
			}
			configDir, err := getConfigDir()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(configDir, activeProfileFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("active profile file was not removed: %v", err)
			}
			tracked, err = getTrackedProfiles()
			if err != nil || len(tracked) != 0 {
				t.Fatalf("deleted profile is still tracked: %v, %v", tracked, err)
			}
			if _, err := Load(name); err == nil || !strings.Contains(err.Error(), "kac login") {
				t.Fatalf("missing profile should give login guidance: %v", err)
			}
			if err := Delete(name); err == nil || !strings.Contains(err.Error(), "not found") {
				t.Fatalf("deleting an absent profile should fail: %v", err)
			}
		})
	}
}

func TestProfileSelectionSurvivesUnrelatedChanges(t *testing.T) {
	isolateStore(t)
	profile := &Profile{Brokers: "unused.invalid:9093", Username: "test-user", Password: "synthetic"}
	for _, name := range []string{"selected", "other"} {
		if err := Store(name, profile); err != nil {
			t.Fatal(err)
		}
	}
	if err := SetActiveProfile("selected"); err != nil {
		t.Fatal(err)
	}
	if err := SetActiveProfile("missing"); err == nil {
		t.Fatal("switching to a nonexistent profile succeeded")
	}
	if err := Delete("other"); err != nil {
		t.Fatal(err)
	}
	if GetActiveProfile() != "selected" {
		t.Fatal("unrelated changes replaced the active profile")
	}
	listed, err := List()
	if err != nil || len(listed) != 1 || listed[0].Name != "selected" || !listed[0].IsActive {
		t.Fatalf("expected only the selected profile, got %v, %v", listed, err)
	}
}

func TestListDiscoversUntrackedProfiles(t *testing.T) {
	isolateStore(t)
	const data = `{"brokers":"unused.invalid:9093","username":"alice","password":"synthetic"}`
	for _, name := range []string{"zulu", "alpha", "default"} {
		if err := keyring.Set(serviceName, name, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := keyring.Set(serviceName, "broken", "{"); err != nil {
		t.Fatal(err)
	}
	if err := keyring.Set("other-service", "unrelated", data); err != nil {
		t.Fatal(err)
	}
	if err := saveTrackedProfiles([]string{"missing", "default", "default"}); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		got, err := List()
		if err != nil || len(got) != 3 || got[0].Name != "default" || !got[0].IsActive || got[1].Name != "alpha" || got[2].Name != "zulu" {
			t.Fatalf("unexpected discovered profiles: %v, %v", got, err)
		}
	}
	check()
	path := filepath.Join(os.Getenv("HOME"), configDirName, "profiles.json")
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	check()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("listing recreated the tracking file: %v", err)
	}
}

func TestListFallsBackWhenEnumerationIsIncomplete(t *testing.T) {
	isolateStore(t)
	for _, name := range []string{"custom", "dev", "selected"} {
		if err := Store(name, &Profile{Brokers: "unused.invalid:9093"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := SetActiveProfile("selected"); err != nil {
		t.Fatal(err)
	}
	if err := saveTrackedProfiles([]string{"custom", "stale"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		users []string
		err   error
	}{
		{"unavailable", nil, errors.New("cannot enumerate")},
		{"empty", nil, nil},
		{"partial", []string{"", "dev", "dev"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := listProfiles(func(string) ([]string, error) { return tc.users, tc.err })
			var names []string
			for _, profile := range got {
				names = append(names, profile.Name)
			}
			if err != nil || !slices.Equal(names, []string{"custom", "dev", "selected"}) || !got[2].IsActive {
				t.Fatalf("unexpected fallback profiles: %v, %v", got, err)
			}
		})
	}
}

func TestCredentialKeyringErrors(t *testing.T) {
	for _, operation := range []string{"store", "load", "delete"} {
		t.Run(operation, func(t *testing.T) {
			isolateStore(t)
			cause := errors.New("keyring unavailable")
			keyring.MockInitWithError(cause)
			var err error
			switch operation {
			case "store":
				err = Store("test", &Profile{Password: "synthetic"})
			case "load":
				_, err = Load("test")
			case "delete":
				err = Delete("test")
			}
			if !errors.Is(err, cause) {
				t.Fatalf("expected wrapped keyring error, got %v", err)
			}
			tracked, err := getTrackedProfiles()
			if err != nil || len(tracked) != 0 {
				t.Fatalf("failed operation changed profile tracking: %v, %v", tracked, err)
			}
		})
	}
}

func TestLoadMalformedProfile(t *testing.T) {
	isolateStore(t)
	if err := keyring.Set(serviceName, "broken", "{"); err != nil {
		t.Fatal(err)
	}
	profile, err := Load("broken")
	if profile != nil || err == nil || !strings.Contains(err.Error(), "unmarshal profile") {
		t.Fatalf("expected explicit corrupt profile error, got %v, %v", profile, err)
	}
}
