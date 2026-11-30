package kafka

import (
	"strings"
	"testing"
)

func TestBrokerURLParsing(t *testing.T) {
	tests := []struct {
		name     string
		brokers  []string
		expected []string
	}{
		{
			name:     "default port",
			brokers:  []string{"kafka1", "kafka2"},
			expected: []string{"kafka1:9092", "kafka2:9092"},
		},
		{
			name:     "custom port",
			brokers:  []string{"kafka1:9093", "kafka2:9094"},
			expected: []string{"kafka1:9093", "kafka2:9094"},
		},
		{
			name:     "mixed ports",
			brokers:  []string{"kafka1:9093", "kafka2"},
			expected: []string{"kafka1:9093", "kafka2:9092"},
		},
		{
			name:     "with domain",
			brokers:  []string{"kafka.example.com:443"},
			expected: []string{"kafka.example.com:443"},
		},
		{
			name:     "with IPv4",
			brokers:  []string{"192.168.1.1", "192.168.1.2:9093"},
			expected: []string{"192.168.1.1:9092", "192.168.1.2:9093"},
		},
		{
			name:     "with IPv6",
			brokers:  []string{"[::1]", "[::1]:9093"},
			expected: []string{"[::1]:9092", "[::1]:9093"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seeds := make([]string, len(tt.brokers))
			for i, broker := range tt.brokers {
				u, err := parseURL(broker)
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				seeds[i] = u
			}

			for i, expected := range tt.expected {
				if seeds[i] != expected {
					t.Errorf("expected %q, got %q", expected, seeds[i])
				}
			}
		})
	}
}

func TestBrokerURLParsingErrors(t *testing.T) {
	tests := []struct {
		name    string
		broker  string
		wantErr bool
	}{
		{
			name:    "empty broker",
			broker:  "",
			wantErr: true,
		},
		{
			name:    "invalid port",
			broker:  "kafka1:abc",
			wantErr: true,
		},
		{
			name:    "invalid IPv6",
			broker:  "[::1",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseURL(tt.broker)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseURL() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestConfigureSASL(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mechanism string
		username  string
		password  string
		wantErr   string
	}{
		{name: "SCRAM-SHA-512", mechanism: "SCRAM-SHA-512", username: "test,user", password: "synthetic"},
		{name: "PLAIN", mechanism: "PLAIN", username: "test,user", password: "synthetic"},
		{name: "invalid mechanism", mechanism: "INVALID", username: "test", password: "synthetic", wantErr: "unsupported SASL mechanism"},
		{name: "empty mechanism", username: "test", password: "synthetic", wantErr: "unsupported SASL mechanism"},
		{name: "lowercase PLAIN", mechanism: "plain", username: "test", password: "synthetic", wantErr: "unsupported SASL mechanism"},
		{name: "lowercase SCRAM", mechanism: "scram-sha-512", username: "test", password: "synthetic", wantErr: "unsupported SASL mechanism"},
		{name: "missing username", mechanism: "PLAIN", password: "synthetic", wantErr: "username is required"},
		{name: "missing password", mechanism: "SCRAM-SHA-512", username: "test", wantErr: "password is required"},
		{name: "mechanism checked before credentials", mechanism: "INVALID", wantErr: "unsupported SASL mechanism"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			auth, err := configureSASL(tt.username, tt.password, tt.mechanism)
			if tt.wantErr != "" {
				if auth != nil || err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("expected no mechanism and error %q, got %v, %v", tt.wantErr, auth, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if auth.Name() != tt.mechanism {
				t.Fatalf("configured %q instead of %q", auth.Name(), tt.mechanism)
			}
			_, initial, err := auth.Authenticate(t.Context(), "unused.invalid:9093")
			if err != nil {
				t.Fatal(err)
			}
			if tt.mechanism == "PLAIN" {
				if string(initial) != "\x00"+tt.username+"\x00"+tt.password {
					t.Fatal("PLAIN authentication did not preserve the credentials")
				}
			} else if !strings.HasPrefix(string(initial), "n,,n=test=2Cuser,r=") {
				t.Fatal("SCRAM authentication did not preserve the username")
			}
		})
	}
}
