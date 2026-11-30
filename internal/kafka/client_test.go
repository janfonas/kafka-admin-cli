package kafka

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestBrokerConnectDiagnostics(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		quiet bool
		want  string
	}{
		{name: "success", want: "Successfully connected to broker test-broker"},
		{name: "failure", err: errors.New("connection refused"), want: "Error establishing connection to broker test-broker: connection refused"},
		{name: "quiet success", quiet: true},
		{name: "quiet failure", quiet: true, err: errors.New("connection refused")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stdout, stderr := captureConnectionOutput(t)
			hook := &brokerConnect{quiet: tt.quiet}
			for range 2 {
				hook.OnBrokerConnect(kgo.BrokerMetadata{Host: "test-broker"}, time.Millisecond, nil, tt.err)
			}
			if got := readConnectionOutput(t, stdout); got != "" {
				t.Errorf("connection diagnostics polluted stdout: %q", got)
			}
			got := readConnectionOutput(t, stderr)
			if tt.want == "" {
				if got != "" {
					t.Errorf("quiet connection wrote diagnostics: %q", got)
				}
			} else if !strings.Contains(got, tt.want) || strings.Count(got, "\n") != 1 {
				t.Errorf("stderr = %q; want one diagnostic containing %q", got, tt.want)
			}
		})
	}
}

func TestBrokerFailureDoesNotCloseClient(t *testing.T) {
	client, err := NewClient([]string{"127.0.0.1:9092"}, "test", "test", "", "PLAIN", false, WithQuiet())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	client.hooks.OnBrokerConnect(kgo.BrokerMetadata{}, 0, nil, errors.New("connection refused"))
	if err := client.client.(*kgo.Client).Context().Err(); err != nil {
		t.Fatalf("one broker failure closed the client: %v", err)
	}
}

func TestNewClientSeedFailover(t *testing.T) {
	healthy := newTestKafkaBroker(t)
	unavailable, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failedAddress := unavailable.Addr().String()
	if err := unavailable.Close(); err != nil {
		t.Fatal(err)
	}

	client, err := NewClient([]string{failedAddress, healthy}, "test", "test", "", "PLAIN", true, WithQuiet())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Ping visits seeds in order, forcing the unavailable seed to be tried first.
	realClient := client.client.(*kgo.Client)
	if err := realClient.Ping(ctx); err != nil {
		t.Fatalf("healthy seed was not usable after the first seed failed: %v", err)
	}
	if err := realClient.Ping(ctx); err != nil {
		t.Fatalf("client did not remain usable after failover: %v", err)
	}
}

func captureConnectionOutput(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	stdout, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		stdout.Close()
		t.Fatal(err)
	}
	previousOut, previousErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = stdout, stderr
	t.Cleanup(func() {
		os.Stdout, os.Stderr = previousOut, previousErr
		stdout.Close()
		stderr.Close()
	})
	return stdout, stderr
}

func readConnectionOutput(t *testing.T, file *os.File) string {
	t.Helper()
	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func newTestKafkaBroker(t *testing.T) string {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{cert}, PrivateKey: privateKey}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					t.Errorf("accept test broker connection: %v", err)
				}
				return
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer conn.Close()
				if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
					t.Errorf("set test broker deadline: %v", err)
					return
				}
				serveTestKafkaConnection(t, conn, listener.Addr().(*net.TCPAddr).Port)
			}()
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		workers.Wait()
	})
	return listener.Addr().String()
}

func serveTestKafkaConnection(t *testing.T, conn net.Conn, port int) {
	t.Helper()
	for {
		var size [4]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(size[:])
		if length < 8 || length > 1<<20 {
			t.Errorf("invalid test broker request length: %d", length)
			return
		}
		request := make([]byte, length)
		if _, err := io.ReadFull(conn, request); err != nil {
			t.Errorf("read test broker request: %v", err)
			return
		}
		var response kmsg.Response
		switch key := int16(binary.BigEndian.Uint16(request[:2])); key {
		case 18:
			versions := kmsg.NewPtrApiVersionsResponse()
			for key, version := range map[int16]int16{3: 0, 17: 1, 18: 0, 36: 1} {
				versions.ApiKeys = append(versions.ApiKeys, kmsg.ApiVersionsResponseApiKey{ApiKey: key, MaxVersion: version})
			}
			response = versions
		case 17:
			handshake := kmsg.NewPtrSASLHandshakeResponse()
			handshake.SupportedMechanisms = []string{"PLAIN"}
			response = handshake
		case 36:
			response = kmsg.NewPtrSASLAuthenticateResponse()
		case 3:
			metadata := kmsg.NewPtrMetadataResponse()
			metadata.Brokers = []kmsg.MetadataResponseBroker{{NodeID: 0, Host: "127.0.0.1", Port: int32(port)}}
			response = metadata
		default:
			t.Errorf("unexpected test broker API key: %d", key)
			return
		}
		response.SetVersion(int16(binary.BigEndian.Uint16(request[2:4])))
		body := append([]byte(nil), request[4:8]...)
		body = response.AppendTo(body)
		packet := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
		packet = append(packet, body...)
		if _, err := conn.Write(packet); err != nil {
			t.Errorf("write test broker response: %v", err)
			return
		}
	}
}
