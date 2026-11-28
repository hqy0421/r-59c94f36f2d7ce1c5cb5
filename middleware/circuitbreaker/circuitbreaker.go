package circuitbreaker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/aegis/circuitbreaker"
	"github.com/go-kratos/aegis/circuitbreaker/sre"
	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	v1 "github.com/go-kratos/gateway/api/gateway/middleware/circuitbreaker/v1"
	"github.com/go-kratos/gateway/client"
	"github.com/go-kratos/gateway/middleware"
	"github.com/go-kratos/gateway/proxy/condition"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/exp/rand"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// gRPC status codes, see https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
const (
	grpcStatusOK       = 0
	grpcStatusCanceled = 1
)

// grpcStatusHeader is the header (or trailer) carrying the final gRPC status.
// gRPC over HTTP/2 sends it in the trailers, after the response body is done.
const grpcStatusHeader = "Grpc-Status"

var clientBuildContext atomic.Pointer[client.BuildContext]

func init() {
	clientBuildContext.Store(client.EmptyBuildContext())
	prometheus.MustRegister(_metricDeniedTotal)
}

func Init(buildContext *client.BuildContext, clientFactory client.Factory) {
	SetBuildContext(buildContext)
	breakerFactory := New(clientFactory)
	middleware.RegisterV2("circuitbreaker", breakerFactory)
}

func SetBuildContext(buildContext *client.BuildContext) {
	clientBuildContext.Store(buildContext)
}

var (
	_metricDeniedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "go",
		Subsystem: "gateway",
		Name:      "requests_circuit_breaker_denied_total",
		Help:      "The total number of denied requests",
	}, []string{"protocol", "method", "path", "service", "basePath"})
)

type ratioTrigger struct {
	*v1.CircuitBreaker_Ratio
	lock sync.Mutex
	rand *rand.Rand
}

func newRatioTrigger(in *v1.CircuitBreaker_Ratio) *ratioTrigger {
	return &ratioTrigger{
		CircuitBreaker_Ratio: in,
		rand:                 rand.New(rand.NewSource(uint64(time.Now().UnixNano()))),
	}
}

func (r *ratioTrigger) Allow() error {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.rand.Int63n(10000) < r.Ratio {
		return nil
	}
	return circuitbreaker.ErrNotAllowed
}
func (*ratioTrigger) MarkSuccess() {}
func (*ratioTrigger) MarkFailed()  {}

type nopTrigger struct{}

func (nopTrigger) Allow() error { return nil }
func (nopTrigger) MarkSuccess() {}
func (nopTrigger) MarkFailed()  {}

func makeBreakerTrigger(in *v1.CircuitBreaker) circuitbreaker.CircuitBreaker {
	switch trigger := in.Trigger.(type) {
	case *v1.CircuitBreaker_SuccessRatio:
		var opts []sre.Option
		if trigger.SuccessRatio.Bucket != 0 {
			opts = append(opts, sre.WithBucket(int(trigger.SuccessRatio.Bucket)))
		}
		if trigger.SuccessRatio.Request != 0 {
			opts = append(opts, sre.WithRequest(int64(trigger.SuccessRatio.Request)))
		}
		if trigger.SuccessRatio.Success != 0 {
			opts = append(opts, sre.WithSuccess(trigger.SuccessRatio.Success))
		}
		if trigger.SuccessRatio.Window != nil {
			opts = append(opts, sre.WithWindow(trigger.SuccessRatio.Window.AsDuration()))
		}
		return sre.NewBreaker(opts...)
	case *v1.CircuitBreaker_Ratio:
		return newRatioTrigger(trigger)
	default:
		log.Warnf("Unrecoginzed circuit breaker trigger: %+v", trigger)
		return nopTrigger{}
	}
}

func makeOnBreakHandler(buildContext *client.BuildContext, in *v1.CircuitBreaker, factory client.Factory) (http.RoundTripper, io.Closer, error) {
	switch action := in.Action.(type) {
	case *v1.CircuitBreaker_BackupService:
		log.Infof("Making backup service as on break handler: %+v", action)
		client, err := factory(buildContext, action.BackupService.Endpoint)
		if err != nil {
			return nil, nil, err
		}
		return client, client, nil
	case *v1.CircuitBreaker_ResponseData:
		log.Infof("Making static response data as on break handler: %+v", action)
		return middleware.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
			resp := &http.Response{
				StatusCode: int(action.ResponseData.StatusCode),
				Header:     http.Header{},
			}
			for _, h := range action.ResponseData.Header {
				resp.Header[h.Key] = h.Value
			}
			resp.Body = io.NopCloser(bytes.NewReader(action.ResponseData.Body))
			return resp, nil
		}), io.NopCloser(nil), nil
	default:
		log.Warnf("Unrecoginzed circuit breaker aciton: %+v", action)
		return middleware.RoundTripperFunc(func(*http.Request) (*http.Response, error) {
			// TBD: on break response
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{},
				Body:       io.NopCloser(&bytes.Buffer{}),
			}, nil
		}), io.NopCloser(nil), nil
	}
}

func isSuccessResponse(conditions []condition.Condition, resp *http.Response) bool {
	return condition.JudgeConditons(conditions, resp, true)
}

func deniedRequestIncr(req *http.Request) {
	labels, ok := middleware.MetricsLabelsFromContext(req.Context())
	if ok {
		_metricDeniedTotal.WithLabelValues(labels.Protocol(), labels.Method(), labels.Path(), labels.Service(), labels.BasePath()).Inc()
		return
	}
}

// outcome is the final settlement of a single proxied call. The breaker is
// only fed by the real ending of the call, never by the interim response
// headers (a gRPC call always arrives with HTTP 200 headers first, while its
// actual status is only known from the trailing grpc-status).
type outcome int

const (
	// outcomeSuccess: the call completed and the configured assertions accept it.
	outcomeSuccess outcome = iota
	// outcomeFailure: the call completed with an upstream business/transport failure.
	outcomeFailure
	// outcomeIncomplete: the upstream went away before producing a final gRPC
	// status. It is a recognizable incomplete response rather than a confirmed
	// upstream business failure.
	outcomeIncomplete
	// outcomeCanceled: the caller gave up on the call. Client cancellation must
	// not be counted as an upstream failure.
	outcomeCanceled
)

// isGRPCRequest reports whether the request targets a gRPC endpoint. The
// endpoint protocol comes from the request-scoped options installed by the
// proxy; the content type covers plain gRPC clients that speak
// application/grpc[+proto|+json].
func isGRPCRequest(req *http.Request) bool {
	if ep, ok := middleware.EndpointFromContext(req.Context()); ok && ep.Protocol == config.Protocol_GRPC {
		return true
	}
	return hasGRPCContentType(req.Header.Get("Content-Type"))
}

func hasGRPCContentType(contentType string) bool {
	// application/grpc, application/grpc+proto, application/grpc+json,
	// application/grpc-web+proto, application/grpc;charset=... ...
	if len(contentType) < len("application/grpc") {
		return false
	}
	if contentType[:len("application/grpc")] != "application/grpc" {
		return false
	}
	rest := contentType[len("application/grpc"):]
	return rest == "" || rest[0] == '+' || rest[0] == ';' || rest[0] == '-'
}

// extractGRPCStatus reads the final gRPC status. The canonical location is the
// response trailers (available once the body has been fully read), but some
// paths surface it in the headers (gRPC-Web, transcoded responses, immediate
// errors). Returns ok=false when no parseable final status is present.
func extractGRPCStatus(resp *http.Response) (code int, ok bool) {
	raw := resp.Trailer.Get(grpcStatusHeader)
	if raw == "" {
		raw = resp.Header.Get(grpcStatusHeader)
	}
	if raw == "" {
		return 0, false
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false
	}
	return parsed, true
}

// isClientCancellation reports whether err represents the caller abandoning the
// call rather than the upstream failing to serve it.
func isClientCancellation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return true
	}
	return errors.Is(err, http.ErrAbortHandler)
}

const (
	// outcomePending marks a call whose real ending has not been observed yet.
	outcomePending uint32 = 0xFFFFFFFF
)

// settle feeds the final outcome of one call into the breaker exactly once.
// Client cancellation and incomplete responses without a final gRPC status do
// not move the breaker's success/failure accounting; everything else does.
func settle(breaker circuitbreaker.CircuitBreaker, result *atomic.Uint32, oc outcome) {
	if !result.CompareAndSwap(outcomePending, uint32(oc)) {
		// the call has already been settled; a single call must be counted once.
		return
	}
	switch oc {
	case outcomeSuccess:
		breaker.MarkSuccess()
	case outcomeFailure:
		breaker.MarkFailed()
	default:
		// incomplete response and client cancellation: do not skew the breaker.
	}
}

// settlingBody wraps the upstream response body so that the breaker is settled
// against the call's real ending: after the body is drained (and gRPC trailers
// are therefore available), on a mid-stream upstream disconnect, or on close.
// The wrapped body preserves every byte and the original Close behavior, so an
// in-flight response that has already started keeps its own result regardless
// of how the breaker state flips for later calls. It also transparently
// forwards the CloseNotify channel used by stream-aware middlewares.
type settlingBody struct {
	resp       *http.Response
	req        *http.Request
	body       io.ReadCloser
	breaker    circuitbreaker.CircuitBreaker
	conditions []condition.Condition
	result     *atomic.Uint32

	notify     chan bool
	notifyOnce sync.Once
	closeOnce  sync.Once
}

func newSettlingBody(resp *http.Response, req *http.Request, breaker circuitbreaker.CircuitBreaker, conditions []condition.Condition, result *atomic.Uint32) *settlingBody {
	return &settlingBody{
		resp:       resp,
		req:        req,
		body:       resp.Body,
		breaker:    breaker,
		conditions: conditions,
		result:     result,
	}
}

var _ middleware.StreamBody = (*settlingBody)(nil)

// CloseNotify forwards the underlying body's close notification when it is
// stream-aware; otherwise it synthesizes one that fires on Close. This keeps
// the wrapped body satisfying middleware.StreamBody.
func (b *settlingBody) CloseNotify() <-chan bool {
	if sb, ok := b.body.(middleware.StreamBody); ok {
		return sb.CloseNotify()
	}
	b.notifyOnce.Do(func() {
		b.notify = make(chan bool)
	})
	return b.notify
}

func (b *settlingBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if err == nil {
		return n, nil
	}
	// EOF means the body finished normally (gRPC trailers are now populated).
	// Any other read error means the upstream disconnected mid-response.
	if errors.Is(err, io.EOF) {
		b.settleOnEnd(nil)
	} else {
		b.settleOnEnd(err)
	}
	return n, err
}

func (b *settlingBody) Close() error {
	err := b.body.Close()
	// Guarantee settlement even if the caller stops reading before the end.
	b.settleOnEnd(nil)
	b.closeOnce.Do(func() {
		if b.notify != nil {
			close(b.notify)
		}
	})
	return err
}

// settleOnEnd resolves the final outcome from the fully observed response and
// settles the breaker at most once.
func (b *settlingBody) settleOnEnd(readErr error) {
	oc := b.judgeOutcome(readErr)
	settle(b.breaker, b.result, oc)
}

func (b *settlingBody) judgeOutcome(readErr error) outcome {
	// The caller abandoned the call while the response was still in flight.
	if isClientCancellation(b.req.Context().Err()) || isClientCancellation(readErr) {
		return outcomeCanceled
	}
	if code, ok := extractGRPCStatus(b.resp); ok {
		if code == grpcStatusCanceled {
			// gRPC-level cancellation is initiated by the caller, not the upstream.
			return outcomeCanceled
		}
		if code != grpcStatusOK {
			return outcomeFailure
		}
		// Final gRPC status is OK; configured assertions still get a say.
		if isSuccessResponse(b.conditions, b.resp) {
			return outcomeSuccess
		}
		return outcomeFailure
	}
	// No final gRPC status was ever received.
	if readErr != nil {
		// The upstream disconnected before completing the response.
		return outcomeIncomplete
	}
	if b.resp.StatusCode != http.StatusOK {
		// A complete non-200 response (e.g. an intermediary 503) without a
		// gRPC status is an upstream failure the breaker should react to.
		return outcomeFailure
	}
	// The body ended cleanly with HTTP 200 yet carries no grpc-status: an
	// unrecognizable incomplete gRPC response.
	return outcomeIncomplete
}

// breakerMiddleware holds the per-middleware-config dependencies and contains
// the settlement logic shared by every request flowing through the breaker.
type breakerMiddleware struct {
	breaker        circuitbreaker.CircuitBreaker
	onBreakHandler http.RoundTripper
	conditions     []condition.Condition
}

// roundTrip runs one call through the breaker. The breaker is only settled
// against the call's real ending: immediately for plain HTTP, and once the gRPC
// body/trailers have been observed for gRPC.
func (m *breakerMiddleware) roundTrip(next http.RoundTripper, req *http.Request) (*http.Response, error) {
	if err := m.breaker.Allow(); err != nil {
		// rejected
		// NOTE: when client reject requests locally,
		// continue add counter let the drop ratio higher.
		m.breaker.MarkFailed()
		deniedRequestIncr(req)
		return m.onBreakHandler.RoundTrip(req)
	}

	result := &atomic.Uint32{}
	result.Store(outcomePending)

	resp, err := next.RoundTrip(req)
	if err != nil {
		// The call never produced a response. Client cancellation is not an
		// upstream failure; anything else is a transport-level failure.
		if isClientCancellation(err) || isClientCancellation(req.Context().Err()) {
			settle(m.breaker, result, outcomeCanceled)
		} else {
			settle(m.breaker, result, outcomeFailure)
		}
		return nil, err
	}

	if !isGRPCRequest(req) {
		// Plain HTTP: the response headers already carry the final status.
		if isSuccessResponse(m.conditions, resp) {
			settle(m.breaker, result, outcomeSuccess)
		} else {
			settle(m.breaker, result, outcomeFailure)
		}
		return resp, nil
	}

	// gRPC: the headers seen now are almost always HTTP 200 while the real
	// status arrives in the trailers after the body. Defer settlement until
	// the call's real ending is observable.
	if resp.Body == nil {
		settle(m.breaker, result, outcomeIncomplete)
		return resp, nil
	}
	resp.Body = newSettlingBody(resp, req, m.breaker, m.conditions, result)
	return resp, nil
}

func New(factory client.Factory) middleware.FactoryV2 {
	return func(c *config.Middleware) (middleware.MiddlewareV2, error) {
		options := &v1.CircuitBreaker{}
		if c.Options != nil {
			if err := anypb.UnmarshalTo(c.Options, options, proto.UnmarshalOptions{Merge: true}); err != nil {
				return nil, err
			}
		}
		breaker := makeBreakerTrigger(options)
		onBreakHandler, closer, err := makeOnBreakHandler(clientBuildContext.Load(), options, factory)
		if err != nil {
			return nil, err
		}
		assertCondtions, err := condition.ParseConditon(options.AssertCondtions...)
		if err != nil {
			return nil, err
		}
		bm := &breakerMiddleware{
			breaker:        breaker,
			onBreakHandler: onBreakHandler,
			conditions:     assertCondtions,
		}

		return middleware.NewWithCloser(func(next http.RoundTripper) http.RoundTripper {
			return middleware.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return bm.roundTrip(next, req)
			})
		}, closer), nil
	}
}
