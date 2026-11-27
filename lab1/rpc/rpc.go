// Package rpc is an intentionally incomplete RMI assignment template.
package rpc

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"sync"
	"time"
	"unicode"
	"strings"
)

const (
	maxArguments       = 8
	maxArgumentBytes   = 1 << 20
	maxRequestBytes    = 4 << 20
	defaultCallTimeout = 5 * time.Second
	
	drainTimeout = 250 * time.Millisecond
)


var serverIOTimeout = 5 * time.Second

type request struct {
	Method string            `json:"method"`
	Args   []json.RawMessage `json:"args"`
}

type response struct {
	OK    bool            `json:"ok"`
	Value json.RawMessage `json:"value,omitempty"`
	Error string          `json:"error,omitempty"`
}

type Server struct {
	receiver   any
	listener   net.Listener
	stopped    chan struct{}
	acceptDone chan struct{}
	workers    sync.WaitGroup
	mu         sync.Mutex 
	lifecycle  sync.Mutex 
}


func NewServer(receiver any) (*Server, error) {
	if receiver == nil {
		return nil, errors.New("receiver cannot be nil")
	}
	value := reflect.ValueOf(receiver)
	if value.Kind() != reflect.Pointer || value.IsNil() {
		return nil, errors.New("receiver must be a non-nil pointer")
	}
	return &Server{receiver: receiver}, nil
}

// TODO 1
func (s *Server) Start(address string) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.listener != nil {
		return errors.New("server already started")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	stopped := make(chan struct{})
	acceptDone := make(chan struct{})
	s.listener = listener
	s.stopped = stopped
	s.acceptDone = acceptDone
	
	go s.acceptLoop(listener, stopped, acceptDone)
	return nil
}


func (s *Server) acceptLoop(listener net.Listener, stopped <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	for {
		connection, err := listener.Accept()
		if err != nil {
			select {
			case <-stopped:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			
			time.Sleep(10 * time.Millisecond)
			continue
		}
		select {
		case <-stopped:
			_ = connection.Close()
			return
		default:
		}
		
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			s.handle(connection)
		}()
	}
}

// TODO 2
func (s *Server) Address() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// TODO 3
func (s *Server) Stop() error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()

	s.mu.Lock()
	listener, stopped, acceptDone := s.listener, s.stopped, s.acceptDone
	s.listener, s.stopped, s.acceptDone = nil, nil, nil
	s.mu.Unlock()

	if listener == nil {
		return nil 
	}
	
	close(stopped)
	err := listener.Close()
	
	<-acceptDone
	s.workers.Wait()
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// TODO 4
func (s *Server) handle(connection net.Conn) {
	defer connection.Close()
	
	defer drainConnection(connection)

	encoder := json.NewEncoder(connection)
	reply := func(resp response) {
		_ = connection.SetWriteDeadline(time.Now().Add(serverIOTimeout))
		_ = encoder.Encode(resp)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			reply(response{Error: fmt.Sprintf("remote method panicked: %v", recovered)})
		}
	}()

	
	_ = connection.SetReadDeadline(time.Now().Add(serverIOTimeout))
	limited := &io.LimitedReader{R: connection, N: maxRequestBytes + 1}
	decoder := json.NewDecoder(limited)
	var req request
	if err := decoder.Decode(&req); err != nil {
		if limited.N <= 0 {
			reply(response{Error: fmt.Sprintf("request is larger than %d bytes", maxRequestBytes)})
		} else {
			reply(response{Error: fmt.Sprintf("invalid request: %v", err)})
		}
		return
	}
	if err := validateRequest(req); err != nil {
		reply(response{Error: err.Error()})
		return
	}
	result, err := s.invoke(req)
	if err != nil {
		reply(response{Error: err.Error()})
		return
	}
	payload, err := json.Marshal(result)
	if err != nil {
		reply(response{Error: fmt.Sprintf("encode result: %v", err)})
		return
	}
	reply(response{OK: true, Value: payload})
}


func drainConnection(connection net.Conn) {
	if tcp, ok := connection.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
	}
	_ = connection.SetReadDeadline(time.Now().Add(drainTimeout))
	_, _ = io.Copy(io.Discard, io.LimitReader(connection, maxRequestBytes))
}

// TODO 5
func validateRequest(req request) error {
	if req.Method == "" {
		return errors.New("method cannot be empty")
	}
	for _, r := range req.Method {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return errors.New("method name cannot contain whitespace or control characters")
		}
	}
	if len(req.Args) > maxArguments {
		return fmt.Errorf("too many arguments: got %d, maximum is %d", len(req.Args), maxArguments)
	}
	total := 0
	for index, argument := range req.Args {
		if len(argument) > maxArgumentBytes {
			return fmt.Errorf("argument %d is larger than %d bytes", index, maxArgumentBytes)
		}
		total += len(argument)
		if total > maxRequestBytes {
			return fmt.Errorf("combined arguments are larger than %d bytes", maxRequestBytes)
		}
	}
	return nil
}

// TODO 6
func (s *Server) invoke(req request) (any, error) {
	method := reflect.ValueOf(s.receiver).MethodByName(req.Method)
	if !method.IsValid() {
		return nil, fmt.Errorf("unknown method %q", req.Method)
	}
	typeOfMethod := method.Type()
	if typeOfMethod.IsVariadic() {
		return nil, fmt.Errorf("method %q is variadic, which is not supported", req.Method)
	}
	
	if err := checkReturnShape(typeOfMethod); err != nil {
		return nil, fmt.Errorf("method %q: %v", req.Method, err)
	}
	if typeOfMethod.NumIn() != len(req.Args) {
		return nil, fmt.Errorf("method %q expects %d arguments, got %d", req.Method, typeOfMethod.NumIn(), len(req.Args))
	}
	arguments := make([]reflect.Value, len(req.Args))
	for index, raw := range req.Args {
		argument := reflect.New(typeOfMethod.In(index))
		if err := json.Unmarshal(raw, argument.Interface()); err != nil {
			return nil, fmt.Errorf("argument %d: %v", index, err)
		}
		arguments[index] = argument.Elem()
	}
	outputs, err := callMethodSafely(method, arguments)
	if err != nil {
		return nil, err
	}
	if len(outputs) == 0 {
		return nil, nil
	}
	if last := outputs[len(outputs)-1]; last.Type().Implements(errorType) {
		if !isNilValue(last) {
			return nil, last.Interface().(error)
		}
		outputs = outputs[:len(outputs)-1]
	}
	if len(outputs) == 0 {
		return nil, nil
	}
	return outputs[0].Interface(), nil
}

var errorType = reflect.TypeOf((*error)(nil)).Elem()


func checkReturnShape(methodType reflect.Type) error {
	switch methodType.NumOut() {
	case 0, 1:
		return nil
	case 2:
		if methodType.Out(1).Implements(errorType) {
			return nil
		}
	}
	return fmt.Errorf("unsupported return shape with %d results", methodType.NumOut())
}

func isNilValue(value reflect.Value) bool {
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func callMethodSafely(method reflect.Value, arguments []reflect.Value) (outputs []reflect.Value, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("remote method panicked: %v", recovered)
		}
	}()
	return method.Call(arguments), nil
}


type Client struct {
	Address string
	Timeout time.Duration
}


func NewClient(address string) (*Client, error) {
	if address == "" {
		return nil, errors.New("address cannot be empty")
	}
	return &Client{Address: address, Timeout: defaultCallTimeout}, nil
}

// TODO 7
func (c *Client) Call(method string, out any, args ...any) error {
	if method == "" {
		return errors.New("method cannot be empty")
	}
	if out != nil {
		if value := reflect.ValueOf(out); value.Kind() != reflect.Pointer || value.IsNil() {
			return fmt.Errorf("out must be a non-nil pointer, got %T", out)
		}
	}
	
	encoded := make([]json.RawMessage, len(args))
	for index, argument := range args {
		payload, err := json.Marshal(argument)
		if err != nil {
			return fmt.Errorf("encode argument %d: %w", index, err)
		}
		encoded[index] = payload
	}

	timeout := c.Timeout
	if timeout <= 0 {
		timeout = defaultCallTimeout
	}
	deadline := time.Now().Add(timeout) 
	dialer := net.Dialer{Deadline: deadline}
	connection, err := dialer.Dial("tcp", c.Address)
	if err != nil {
		return ioError(fmt.Sprintf("connect to %s", c.Address), err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(deadline); err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	if err := json.NewEncoder(connection).Encode(request{Method: method, Args: encoded}); err != nil {
		return ioError("send request", err)
	}
	var resp response
	if err := json.NewDecoder(connection).Decode(&resp); err != nil {
		if errors.Is(err, io.EOF) || strings.Contains(err.Error(), "forcibly closed") || strings.Contains(err.Error(), "connection reset") {
			return errors.New("read response: server closed the connection without a response")
		}
		return ioError("read response", err)
	}
	if !resp.OK {
		if resp.Error == "" {
			return errors.New("remote call failed without an error message")
		}
		return fmt.Errorf("remote error: %s", resp.Error)
	}
	if out == nil || len(resp.Value) == 0 {
		return nil
	}
	if err := json.Unmarshal(resp.Value, out); err != nil {
		return fmt.Errorf("decode result into %T: %w", out, err)
	}
	return nil
}

// ioError labels a network failure and makes timeouts easy to recognise.
func ioError(action string, err error) error {
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Errorf("%s: timed out: %w", action, err)
	}
	return fmt.Errorf("%s: %w", action, err)
}
