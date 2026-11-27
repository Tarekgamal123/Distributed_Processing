package rpc

import (
	"encoding/json"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// shapeService has methods the server must refuse or survive.
type shapeService struct{}

func (*shapeService) Variadic(values ...int) int { return len(values) }

func (*shapeService) TooManyResults() (int, int, error) { return 1, 2, nil }

func (*shapeService) BadSecondResult() (int, string) { return 1, "x" }

func (*shapeService) Nothing() {}

// BadMarshal returns a value whose JSON encoding panics. The panic happens in
// handle (not in the reflected call), so it exercises handle's own recover.
func (*shapeService) BadMarshal() panickingValue { return panickingValue{} }

type panickingValue struct{}

func (panickingValue) MarshalJSON() ([]byte, error) { panic("marshal boom") }

func newUnstartedServer(t *testing.T, receiver any) *Server {
	t.Helper()
	server, err := NewServer(receiver)
	if err != nil {
		t.Fatal(err)
	}
	return server
}

func startServerFor(t *testing.T, receiver any) *Server {
	t.Helper()
	server := newUnstartedServer(t, receiver)
	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	return server
}

// rawCall sends payload as-is over a fresh connection and decodes one response.
func rawCall(t *testing.T, address, payload string) response {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := connection.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	var result response
	if err := json.NewDecoder(connection).Decode(&result); err != nil {
		t.Fatalf("payload %q: no response: %v", payload, err)
	}
	return result
}

// ---- Server lifecycle (Tasks 1-3) ----

func TestStartOnFixedAddress(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()

	server := newUnstartedServer(t, &testService{})
	if err := server.Start(address); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	if got := server.Address(); got != address {
		t.Fatalf("Address() = %q, want %q", got, address)
	}
	var sum int
	if err := testClient(t, server).Call("Add", &sum, 1, 2); err != nil || sum != 3 {
		t.Fatalf("Call() = %d, %v; want 3, nil", sum, err)
	}
}

func TestAddressReportsActualPortForPortZero(t *testing.T) {
	server := startTestServer(t)
	_, port, err := net.SplitHostPort(server.Address())
	if err != nil {
		t.Fatalf("Address() %q is not host:port: %v", server.Address(), err)
	}
	if port == "" || port == "0" {
		t.Fatalf("Address() %q still has the requested port 0", server.Address())
	}
}

func TestStartFailuresReturnErrorsAndKeepServerUsable(t *testing.T) {
	server := newUnstartedServer(t, &testService{})
	if err := server.Start("127.0.0.1:not-a-port"); err == nil {
		t.Fatal("Start with an invalid address succeeded")
	}
	if got := server.Address(); got != "" {
		t.Fatalf("Address after failed Start = %q, want empty", got)
	}

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	if err := server.Start(occupied.Addr().String()); err == nil {
		t.Fatal("Start on a port that is already in use succeeded")
	}

	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("Start after failed attempts: %v", err)
	}
	defer server.Stop()
}

func TestStopBeforeStartDoesNotBreakStart(t *testing.T) {
	server := newUnstartedServer(t, &testService{})
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("Start after Stop-before-Start: %v", err)
	}
	defer server.Stop()
}

func TestConcurrentStopIsSafe(t *testing.T) {
	server := startTestServer(t)
	var group sync.WaitGroup
	results := make(chan error, 5)
	for index := 0; index < 5; index++ {
		group.Add(1)
		go func() {
			defer group.Done()
			results <- server.Stop()
		}()
	}
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("concurrent Stop: %v", err)
		}
	}
	if got := server.Address(); got != "" {
		t.Fatalf("Address after Stop = %q, want empty", got)
	}
}

func TestRestartedServerServesCalls(t *testing.T) {
	server := newUnstartedServer(t, &testService{})
	for round := 0; round < 3; round++ {
		if err := server.Start("127.0.0.1:0"); err != nil {
			t.Fatalf("round %d Start: %v", round, err)
		}
		var result string
		if err := testClient(t, server).Call("NoArgs", &result); err != nil || result != "ready" {
			t.Fatalf("round %d Call() = %q, %v", round, result, err)
		}
		if err := server.Stop(); err != nil {
			t.Fatalf("round %d Stop: %v", round, err)
		}
	}
}

func TestStoppedServerRefusesConnections(t *testing.T) {
	server := newUnstartedServer(t, &testService{})
	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	address := server.Address()
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(address)
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 200 * time.Millisecond
	if err := client.Call("NoArgs", nil); err == nil {
		t.Fatal("Call to a stopped server succeeded")
	}
}

// ---- validateRequest (Task 4) ----

func TestValidateRequestRejectsUnicodeWhitespace(t *testing.T) {
	for _, method := range []string{"Bad\tMethod", "Bad\u00a0Method", "Bad\u2003Method", "Bad\x00Method"} {
		err := validateRequest(request{Method: method})
		if err == nil || !strings.Contains(err.Error(), "whitespace") {
			t.Fatalf("validateRequest(%q) = %v, want whitespace error", method, err)
		}
	}
}

func TestValidateRequestAcceptsExactLimits(t *testing.T) {
	atLimit := make(json.RawMessage, maxArgumentBytes)
	cases := map[string]request{
		"maxArguments":    {Method: "Add", Args: make([]json.RawMessage, maxArguments)},
		"one big arg":     {Method: "Add", Args: []json.RawMessage{atLimit}},
		"maxRequestBytes": {Method: "Add", Args: []json.RawMessage{atLimit, atLimit, atLimit, atLimit}},
	}
	for name, req := range cases {
		if err := validateRequest(req); err != nil {
			t.Fatalf("%s: request exactly at the limit rejected: %v", name, err)
		}
	}
}

// ---- invoke (Task 6) ----

func TestInvokeDirectly(t *testing.T) {
	server := newUnstartedServer(t, &testService{})
	args := func(values ...string) []json.RawMessage {
		result := make([]json.RawMessage, len(values))
		for index, value := range values {
			result[index] = json.RawMessage(value)
		}
		return result
	}
	tests := []struct {
		name      string
		method    string
		args      []json.RawMessage
		wantValue any
		wantErr   string
	}{
		{name: "no args", method: "NoArgs", wantValue: "ready"},
		{name: "typed args", method: "Add", args: args("2", "3"), wantValue: 5},
		{name: "string arg", method: "Echo", args: args(`"hi"`), wantValue: "hi"},
		{name: "no result", method: "NoResult", wantValue: nil},
		{name: "only error nil", method: "OnlyError", args: args("false"), wantValue: nil},
		{name: "only error set", method: "OnlyError", args: args("true"), wantErr: "requested failure"},
		{name: "value and error ok", method: "Ping", args: args("3"), wantValue: "Pong3"},
		{name: "value and error failed", method: "Ping", args: args("-1"), wantErr: "non-negative"},
		{name: "unknown method", method: "Missing", wantErr: "unknown method"},
		{name: "unexported method", method: "slowStarted", wantErr: "unknown method"},
		{name: "too few args", method: "Add", args: args("1"), wantErr: "expects 2 arguments, got 1"},
		{name: "too many args", method: "NoArgs", args: args("1"), wantErr: "expects 0 arguments, got 1"},
		{name: "wrong json type", method: "Add", args: args(`"x"`, "2"), wantErr: "argument 0"},
		{name: "second arg wrong type", method: "Add", args: args("1", "true"), wantErr: "argument 1"},
		{name: "panic", method: "Panic", wantErr: "panicked"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := server.invoke(request{Method: test.method, Args: test.args})
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("invoke() error = %v, want text %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("invoke() unexpected error: %v", err)
			}
			if got != test.wantValue {
				t.Fatalf("invoke() = %#v, want %#v", got, test.wantValue)
			}
		})
	}
}

func TestInvokeRejectsUnsupportedShapes(t *testing.T) {
	server := newUnstartedServer(t, &shapeService{})
	for method, want := range map[string]string{
		"Variadic":        "variadic",
		"TooManyResults":  "unsupported return shape",
		"BadSecondResult": "unsupported return shape",
	} {
		_, err := server.invoke(request{Method: method})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("invoke(%s) error = %v, want text %q", method, err, want)
		}
	}
}

// ---- handle / protocol (Task 5) ----

func TestRawProtocolRoundTripAndConnectionClosed(t *testing.T) {
	server := startTestServer(t)
	connection, err := net.Dial("tcp", server.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := connection.Write([]byte(`{"method":"Add","args":[2,3]}` + "\n")); err != nil {
		t.Fatal(err)
	}
	var result response
	if err := json.NewDecoder(connection).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if !result.OK || string(result.Value) != "5" || result.Error != "" {
		t.Fatalf("response = %+v, want ok=true value=5", result)
	}
	// The server must close the connection after the single response.
	rest, err := io.ReadAll(connection)
	if err != nil {
		t.Fatalf("connection was not closed by the server: %v", err)
	}
	if strings.TrimSpace(string(rest)) != "" {
		t.Fatalf("unexpected extra data after response: %q", rest)
	}
}

func TestErrorResponseShape(t *testing.T) {
	server := startTestServer(t)
	result := rawCall(t, server.Address(), `{"method":"Missing","args":[]}`+"\n")
	if result.OK || result.Value != nil || !strings.Contains(result.Error, `unknown method "Missing"`) {
		t.Fatalf("response = %+v, want ok=false with unknown method error", result)
	}
}

func TestServerSurvivesBadRequests(t *testing.T) {
	server := startTestServer(t)
	payloads := []string{
		"not json\n",
		"[]\n",
		`{"method":5}` + "\n",
		`{"method":"Add","args":"x"}` + "\n",
		`{"method":"Bad Name","args":[]}` + "\n",
		`{"method":"","args":[]}` + "\n",
		`{"method":"Add","args":[1,2,3,4,5,6,7,8,9]}` + "\n",
		`{"method":"Add","args":[1]}` + "\n",
	}
	for _, payload := range payloads {
		if result := rawCall(t, server.Address(), payload); result.OK || result.Error == "" {
			t.Fatalf("payload %q: response = %+v, want an error response", payload, result)
		}
	}
	var sum int
	if err := testClient(t, server).Call("Add", &sum, 20, 22); err != nil || sum != 42 {
		t.Fatalf("server unusable after bad requests: %d, %v", sum, err)
	}
}

func TestPanicInsideHandleBecomesErrorResponse(t *testing.T) {
	server := startServerFor(t, &shapeService{})
	client := testClient(t, server)
	var out panickingValue
	err := client.Call("BadMarshal", &out)
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("BadMarshal error = %v, want panic error", err)
	}
	if err := client.Call("Nothing", nil); err != nil {
		t.Fatalf("server unusable after a panic: %v", err)
	}
}

func TestIdleConnectionDoesNotHangServer(t *testing.T) {
	previous := serverIOTimeout
	serverIOTimeout = 100 * time.Millisecond
	t.Cleanup(func() { serverIOTimeout = previous })

	server := startTestServer(t)
	connection, err := net.Dial("tcp", server.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))
	var result response
	if err := json.NewDecoder(connection).Decode(&result); err != nil {
		t.Fatalf("idle connection got no response: %v", err)
	}
	if result.OK || result.Error == "" {
		t.Fatalf("response = %+v, want an error response", result)
	}
	start := time.Now()
	if err := server.Stop(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Stop took %v with an idle client connected", elapsed)
	}
}

// ---- Client (Task 7) ----

func TestClientRejectsBadInputBeforeConnecting(t *testing.T) {
	// Nothing listens here: any error must come from validation, not the network.
	client, err := NewClient("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = 50 * time.Millisecond

	if err := client.Call("", nil); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty method error = %v", err)
	}
	var notPointer int
	if err := client.Call("Add", notPointer, 1, 2); err == nil || !strings.Contains(err.Error(), "non-nil pointer") {
		t.Fatalf("non-pointer out error = %v", err)
	}
	var nilPointer *int
	if err := client.Call("Add", nilPointer, 1, 2); err == nil || !strings.Contains(err.Error(), "non-nil pointer") {
		t.Fatalf("nil pointer out error = %v", err)
	}
	var echoed string
	if err := client.Call("Echo", &echoed, make(chan int)); err == nil || !strings.Contains(err.Error(), "encode") {
		t.Fatalf("unencodable argument error = %v", err)
	}
}

func TestClientTimeoutErrorMentionsTimeout(t *testing.T) {
	server := startTestServer(t)
	client := testClient(t, server)
	client.Timeout = 20 * time.Millisecond
	var result string
	err := client.Call("Slow", &result)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("Call() error = %v, want a timeout error", err)
	}
}

func TestClientNoResultWithOutPointer(t *testing.T) {
	server := startTestServer(t)
	client := testClient(t, server)
	result := "unchanged"
	if err := client.Call("NoResult", &result); err != nil {
		t.Fatal(err)
	}
	if result != "unchanged" {
		t.Fatalf("result = %q, want it untouched", result)
	}
}

func TestClientLargeButValidRequest(t *testing.T) {
	server := startTestServer(t)
	client := testClient(t, server)
	value := strings.Repeat("x", maxArgumentBytes/2)
	var echoed string
	if err := client.Call("Echo", &echoed, value); err != nil {
		t.Fatal(err)
	}
	if echoed != value {
		t.Fatalf("echoed %d bytes, want %d", len(echoed), len(value))
	}
}

func TestClientReportsServerThatClosesWithoutResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		connection, err := listener.Accept()
		if err == nil {
			_ = connection.Close()
		}
	}()
	client, err := NewClient(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	client.Timeout = time.Second
	if err := client.Call("NoArgs", nil); err == nil || !strings.Contains(err.Error(), "closed the connection") {
		t.Fatalf("Call() error = %v, want a 'closed the connection' error", err)
	}
}
