package circuitbreaker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/go-kratos/aegis/circuitbreaker"
	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	v1 "github.com/go-kratos/gateway/api/gateway/middleware/circuitbreaker/v1"
	"github.com/go-kratos/gateway/middleware"
	"github.com/go-kratos/gateway/proxy/condition"
	"google.golang.org/protobuf/types/known/anypb"
)

// recordingBreaker records every accounting call so tests can assert the
// breaker is fed the real ending of each call exactly once.
type recordingBreaker struct {
	allowErr error
	success  int
	failed   int
}

func (r *recordingBreaker) Allow() error { return r.allowErr }
func (r *recordingBreaker) MarkSuccess() { r.success++ }
func (r *recordingBreaker) MarkFailed()  { r.failed++ }

var _ circuitbreaker.CircuitBreaker = (*recordingBreaker)(nil)

// stubCondition implements condition.Condition for tests.
type stubCondition struct{ match bool }

func (s stubCondition) Prepare() error            { return nil }
func (s stubCondition) Judge(*http.Response) bool { return s.match }

var _ condition.Condition = stubCondition{}

// errReadCloser returns the given bytes then the given error on Read.
type errReadCloser struct {
	data []byte
	err  error
	pos  int
}

func (e *errReadCloser) Read(p []byte) (int, error) {
	if e.pos >= len(e.data) {
		if e.err != nil {
			return 0, e.err
		}
		return 0, io.EOF
	}
	n := copy(p, e.data[e.pos:])
	e.pos += n
	return n, nil
}

func (e *errReadCloser) Close() error { return nil }

// notifyReadCloser is an errReadCloser that also implements middleware.StreamBody.
type notifyReadCloser struct {
	errReadCloser
	done chan bool
	once chan struct{}
}

func newNotifyReadCloser(data []byte) *notifyReadCloser {
	return &notifyReadCloser{
		errReadCloser: errReadCloser{data: data},
		done:          make(chan bool),
		once:          make(chan struct{}),
	}
}

func (n *notifyReadCloser) CloseNotify() <-chan bool { return n.done }

func (n *notifyReadCloser) Close() error {
	select {
	case <-n.once:
	default:
		close(n.once)
		close(n.done)
	}
	return nil
}

// blockingBody blocks on Read until release is closed, then returns the
// configured error — mirroring an http2 stream interrupted by the caller.
type blockingBody struct {
	release chan struct{}
	err     error
}

func newBlockingBody(err error) *blockingBody {
	return &blockingBody{release: make(chan struct{}), err: err}
}

func (b *blockingBody) Read(p []byte) (int, error) {
	<-b.release
	return 0, b.err
}

func (b *blockingBody) Close() error {
	select {
	case <-b.release:
	default:
		close(b.release)
	}
	return nil
}

// newGRPCRequest builds a request scoped to a gRPC endpoint, like the proxy does.
func newGRPCRequest(ctx context.Context) *http.Request {
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://upstream/svc/Method", bytes.NewBuffer(nil))
	req.Header.Set("Content-Type", "application/grpc")
	opts := middleware.NewRequestOptions(&config.Endpoint{Protocol: config.Protocol_GRPC})
	return req.WithContext(middleware.NewRequestContext(req.Context(), opts))
}

func newHTTPRequest(ctx context.Context) *http.Request {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://upstream/foo", bytes.NewBuffer(nil))
	opts := middleware.NewRequestOptions(&config.Endpoint{Protocol: config.Protocol_HTTP})
	return req.WithContext(middleware.NewRequestContext(req.Context(), opts))
}

func newTestMiddleware(breaker circuitbreaker.CircuitBreaker, conds ...condition.Condition) *breakerMiddleware {
	return &breakerMiddleware{
		breaker: breaker,
		onBreakHandler: middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(&bytes.Buffer{}),
			}, nil
		}),
		conditions: conds,
	}
}

func grpcResponse(trailer http.Header, body io.ReadCloser) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{},
		Trailer:    trailer,
		Body:       body,
	}
}

func drain(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// The key scenario: HTTP 200 headers arrive first, the gRPC status only shows
// up in the trailers once the body is fully transferred.
func TestGRPCSuccessStatusInTrailer(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"0"}},
			&errReadCloser{data: []byte("grpc-payload")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	// Right after RoundTrip returns, the breaker must not have been settled
	// from the HTTP 200 headers alone.
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("breaker settled before body transfer: success=%d failed=%d", breaker.success, breaker.failed)
	}
	drain(t, resp)
	if breaker.success != 1 || breaker.failed != 0 {
		t.Fatalf("want one success from grpc-status=0, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

func TestGRPCFailureStatusInTrailer(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"14"}}, // UNAVAILABLE
			&errReadCloser{data: []byte("err")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("want one failure from grpc-status=14, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// A status surfaced in headers (gRPC-Web / immediate error) must be honored.
func TestGRPCStatusInHeader(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		resp := grpcResponse(http.Header{}, &errReadCloser{data: []byte("x")})
		resp.Header.Set("Grpc-Status", "13") // INTERNAL
		return resp, nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("want failure from header grpc-status=13, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// Upstream disconnects mid-body without ever sending a final gRPC status:
// a recognizable incomplete response, not an upstream business failure.
func TestGRPCUpstreamDisconnectNoStatus(t *testing.T) {
	breaker := &recordingBreaker{}
	disconnect := errors.New("upstream: connection reset by peer")
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{},
			&errReadCloser{data: []byte("partial"), err: disconnect},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	_, copyErr := io.Copy(io.Discard, resp.Body)
	if !errors.Is(copyErr, disconnect) {
		t.Fatalf("want disconnect error propagated, got %v", copyErr)
	}
	_ = resp.Body.Close()
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("incomplete response must not move breaker, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// Clean body end but no grpc-status anywhere: still an incomplete response.
func TestGRPCBodyEndsWithoutStatus(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(http.Header{}, &errReadCloser{data: []byte("data")}), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("missing grpc-status must not count success/failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// The caller cancels while the response is still streaming: not an upstream
// business failure.
func TestGRPCClientCancelMidStream(t *testing.T) {
	breaker := &recordingBreaker{}
	body := newBlockingBody(context.Canceled)
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(http.Header{}, body), nil
	})
	bm := newTestMiddleware(breaker)

	ctx, cancel := context.WithCancel(context.Background())
	resp, err := bm.roundTrip(upstream, newGRPCRequest(ctx))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	// caller gives up while the body is still being transferred
	cancel()
	close(body.release)

	buf := make([]byte, 16)
	if _, err := resp.Body.Read(buf); !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled from read, got %v", err)
	}
	_ = resp.Body.Close()
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("client cancellation must not count as failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// When only the request context is canceled (the body read itself returns a
// generic error), the context cancellation still wins the classification.
func TestGRPCCanceledContextWinsClassification(t *testing.T) {
	breaker := &recordingBreaker{}
	body := newBlockingBody(errors.New("unexpected EOF"))
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(http.Header{}, body), nil
	})
	bm := newTestMiddleware(breaker)

	ctx, cancel := context.WithCancel(context.Background())
	resp, err := bm.roundTrip(upstream, newGRPCRequest(ctx))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	cancel()
	close(body.release)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("canceled context must not count as failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// gRPC-level Canceled (code 1) in the trailers is caller-initiated, not upstream.
func TestGRPCCanceledStatusCode(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"1"}},
			&errReadCloser{data: []byte("x")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("grpc Canceled must not count as failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// A RoundTrip error caused by caller cancellation is not an upstream failure.
func TestRoundTripClientCanceled(t *testing.T) {
	breaker := &recordingBreaker{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	})
	bm := newTestMiddleware(breaker)

	_, err := bm.roundTrip(upstream, newGRPCRequest(ctx))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if breaker.success != 0 || breaker.failed != 0 {
		t.Fatalf("canceled RoundTrip must not count, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// A genuine transport-level RoundTrip failure counts against the breaker.
func TestRoundTripUpstreamError(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial: connection refused")
	})
	bm := newTestMiddleware(breaker)

	if _, err := bm.roundTrip(upstream, newGRPCRequest(context.Background())); err == nil {
		t.Fatal("want an error")
	}
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("want one failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// One call settles exactly once even if Read-to-EOF and Close both fire.
func TestSettledExactlyOnce(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"0"}},
			&errReadCloser{data: []byte("abc")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body) // EOF settles
	_ = resp.Body.Close()
	_ = resp.Body.Close() // repeated close must not double-settle
	if breaker.success != 1 {
		t.Fatalf("want exactly one success, got %d (failed=%d)", breaker.success, breaker.failed)
	}
}

// When the breaker is open, new calls take the fallback path immediately and
// the upstream is never contacted.
func TestOpenBreakerUsesFallback(t *testing.T) {
	breaker := &recordingBreaker{allowErr: circuitbreaker.ErrNotAllowed}
	upstreamCalled := false
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		upstreamCalled = true
		return &http.Response{StatusCode: http.StatusOK}, nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("fallback must not error: %v", err)
	}
	if upstreamCalled {
		t.Fatal("upstream must not be called when breaker is open")
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want fallback 503, got %d", resp.StatusCode)
	}
	// rejection itself feeds the failure counter (per existing semantics)
	if breaker.failed != 1 {
		t.Fatalf("want one rejection failure, got %d", breaker.failed)
	}
}

// An in-flight response keeps its own result even though other failures flip
// the breaker for later calls. The first call's body transfers intact.
func TestInFlightResponseKeepsOwnResult(t *testing.T) {
	breaker := &recordingBreaker{}
	payload := []byte("the-response-that-was-already-flying")
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"0"}},
			&errReadCloser{data: payload},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	// simulate the breaker opening for other traffic while this body transfers
	breaker.MarkFailed()
	got, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		t.Fatalf("in-flight body must remain readable: %v", readErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("body altered: want %q got %q", payload, got)
	}
	_ = resp.Body.Close()
	// one external failure plus this call's single success
	if breaker.success != 1 || breaker.failed != 1 {
		t.Fatalf("in-flight call records its own success once, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// Non-gRPC HTTP requests keep the original immediate-settlement semantics.
func TestHTTPRequestSettlesImmediately(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       io.NopCloser(&bytes.Buffer{}),
		}, nil
	})
	// a condition that never matches models the 500 failing the assertions
	bm := newTestMiddleware(breaker, stubCondition{match: false})

	resp, err := bm.roundTrip(upstream, newHTTPRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("HTTP 500 must settle as failure immediately, got success=%d failed=%d", breaker.success, breaker.failed)
	}
	drain(t, resp)
	if breaker.failed != 1 {
		t.Fatalf("HTTP settlement must happen once, failed=%d", breaker.failed)
	}
}

// With no assertions configured, any plain HTTP response is a success, which
// matches the pre-existing default (empty conditions => onEmpty success).
func TestHTTPNoConditionsDefaultsToSuccess(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Body:       io.NopCloser(&bytes.Buffer{}),
		}, nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newHTTPRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if breaker.success != 1 || breaker.failed != 0 {
		t.Fatalf("empty assertions default to success, got success=%d failed=%d", breaker.success, breaker.failed)
	}
	drain(t, resp)
	if breaker.success != 1 {
		t.Fatalf("HTTP settlement must happen once, success=%d", breaker.success)
	}
}

// The configured assert conditions still decide success for an OK gRPC status.
func TestGRPCOKWithFailingAssertCondition(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"0"}},
			&errReadCloser{data: []byte("x")},
		), nil
	})
	// condition that never matches -> empty/non-matching assertions reject the response
	bm := newTestMiddleware(breaker, stubCondition{match: false})

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("failing assert condition turns OK into failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// The wrapped body must keep satisfying middleware.StreamBody so stream-aware
// middlewares (e.g. logging's deferred access log) keep working, and must
// forward the underlying CloseNotify channel.
func TestSettlingBodyForwardsCloseNotify(t *testing.T) {
	breaker := &recordingBreaker{}
	inner := newNotifyReadCloser([]byte("stream"))
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(http.Header{"Grpc-Status": []string{"0"}}, inner), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	sb, ok := resp.Body.(middleware.StreamBody)
	if !ok {
		t.Fatal("wrapped body must implement middleware.StreamBody")
	}
	ch := sb.CloseNotify()
	select {
	case <-ch:
		t.Fatal("notify channel must stay open before Close")
	default:
	}
	_ = resp.Body.Close()
	select {
	case <-ch:
	default:
		t.Fatal("notify channel must close after Close (forwarded from inner body)")
	}
}

// When the inner body is not stream-aware, a synthesized channel fires on Close.
func TestSettlingBodySynthesizesCloseNotify(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"0"}},
			&errReadCloser{data: []byte("x")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	sb := resp.Body.(middleware.StreamBody)
	ch := sb.CloseNotify()
	_ = resp.Body.Close()
	select {
	case <-ch:
	default:
		t.Fatal("synthesized notify channel must fire on Close")
	}
}

func TestHasGRPCContentType(t *testing.T) {
	cases := map[string]bool{
		"application/grpc":           true,
		"application/grpc+proto":     true,
		"application/grpc+json":      true,
		"application/grpc;charset=x": true,
		"application/grpc-web+proto": true,
		"application/grpc-web":       true,
		"application/json":           false,
		"":                           false,
		"text/grpc":                  false,
	}
	for ct, want := range cases {
		if got := hasGRPCContentType(ct); got != want {
			t.Errorf("hasGRPCContentType(%q) = %v, want %v", ct, got, want)
		}
	}
}

// A complete non-200 response (e.g. an intermediary 503) with no gRPC status
// is still an upstream failure the breaker must react to.
func TestGRPCNonOKHTTPStatusWithoutGrpcStatus(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		resp := grpcResponse(http.Header{}, &errReadCloser{data: []byte("busy")})
		resp.StatusCode = http.StatusServiceUnavailable
		return resp, nil
	})
	bm := newTestMiddleware(breaker)

	resp, err := bm.roundTrip(upstream, newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.failed != 1 || breaker.success != 0 {
		t.Fatalf("non-200 without grpc-status must be a failure, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

// A request on a plain-HTTP endpoint but with a gRPC content type is still
// treated as gRPC (defensive path when endpoint metadata is unavailable).
func TestGRPCContentTypeDrivesDetection(t *testing.T) {
	breaker := &recordingBreaker{}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		return grpcResponse(
			http.Header{"Grpc-Status": []string{"14"}},
			&errReadCloser{data: []byte("x")},
		), nil
	})
	bm := newTestMiddleware(breaker)

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "http://upstream/m", bytes.NewBuffer(nil))
	req.Header.Set("Content-Type", "application/grpc-web+proto")
	// no endpoint options: detection falls back to content type
	resp, err := bm.roundTrip(upstream, req)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	drain(t, resp)
	if breaker.failed != 1 {
		t.Fatalf("want gRPC-style failure via content type, got success=%d failed=%d", breaker.success, breaker.failed)
	}
}

func TestExtractGRPCStatus(t *testing.T) {
	// trailer wins over header
	resp := &http.Response{
		Header:  http.Header{"Grpc-Status": []string{"13"}},
		Trailer: http.Header{"Grpc-Status": []string{"14"}},
	}
	if code, ok := extractGRPCStatus(resp); !ok || code != 14 {
		t.Fatalf("want trailer code 14, got %d ok=%v", code, ok)
	}
	// fallback to header
	resp = &http.Response{Header: http.Header{"Grpc-Status": []string{"5"}}, Trailer: http.Header{}}
	if code, ok := extractGRPCStatus(resp); !ok || code != 5 {
		t.Fatalf("want header code 5, got %d ok=%v", code, ok)
	}
	// missing
	resp = &http.Response{Header: http.Header{}, Trailer: http.Header{}}
	if _, ok := extractGRPCStatus(resp); ok {
		t.Fatal("want ok=false when no status present")
	}
	// unparsable
	resp = &http.Response{Trailer: http.Header{"Grpc-Status": []string{"not-a-code"}}}
	if _, ok := extractGRPCStatus(resp); ok {
		t.Fatal("want ok=false for unparsable status")
	}
}

// TestNewFactoryWiresEndToEnd exercises the real config-driven factory to make
// sure the gRPC deferral path is wired through the public constructor.
func TestNewFactoryWiresEndToEnd(t *testing.T) {
	cfg := &config.Middleware{Name: "circuitbreaker"}
	anyCfg, err := anypb.New(&v1.CircuitBreaker{
		Trigger: &v1.CircuitBreaker_Ratio{Ratio: 0}, // always reject
		Action: &v1.CircuitBreaker_ResponseData{
			ResponseData: &v1.ResponseData{StatusCode: http.StatusTooManyRequests, Body: []byte("break")},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Options = anyCfg
	mw, err := New(nil)(cfg)
	if err != nil {
		t.Fatalf("factory error: %v", err)
	}
	upstream := middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("upstream must be unreachable while breaker rejects")
		return nil, nil
	})
	resp, err := mw.Process(upstream).RoundTrip(newGRPCRequest(context.Background()))
	if err != nil {
		t.Fatalf("fallback response expected, got %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusTooManyRequests || string(body) != "break" {
		t.Fatalf("want configured fallback 429/break, got %d/%q", resp.StatusCode, body)
	}
	_ = mw.Close()
}
