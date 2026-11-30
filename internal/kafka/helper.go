package kafka

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// parseURL Parses a broker address string into a valid Kafka broker URL with port.
// If no port is specified, defaults to 9092. Handles IPv6 addresses by wrapping them in brackets.
func parseURL(broker string) (string, error) {
	if broker == "" {
		return "", fmt.Errorf("empty broker address")
	}

	u, err := url.Parse("//" + broker)
	if err != nil {
		return "", err
	}

	hostname := u.Hostname()
	if strings.Contains(hostname, ":") && !strings.HasPrefix(hostname, "[") {
		hostname = "[" + hostname + "]"
	}

	if u.Port() == "" {
		return fmt.Sprintf("%s:9092", hostname), nil
	}
	return fmt.Sprintf("%s:%s", hostname, u.Port()), nil
}

// configureSASL builds a SCRAM-SHA-512 or PLAIN mechanism with the supplied credentials.
func configureSASL(username, password, mechanism string) (sasl.Mechanism, error) {
	var auth sasl.Mechanism
	switch mechanism {
	case "SCRAM-SHA-512":
		auth = scram.Auth{User: username, Pass: password}.AsSha512Mechanism()
	case "PLAIN":
		auth = plain.Auth{User: username, Pass: password}.AsMechanism()
	default:
		return nil, fmt.Errorf("unsupported SASL mechanism: %s", mechanism)
	}

	if username == "" {
		return nil, fmt.Errorf("username is required")
	}
	if password == "" {
		return nil, fmt.Errorf("password is required")
	}

	return auth, nil
}
