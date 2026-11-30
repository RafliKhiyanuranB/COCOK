package rpc

import (
	"container/list"
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	cocoksync "github.com/cocok/cocok/internal/sync"
	"github.com/cocok/cocok/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	metaClientID = "x-cocok-client-id"
	metaSeq      = "x-cocok-seq"
	metaLamport  = "x-cocok-lamport"
	metaVClock   = "x-cocok-vclock"
	metaCRC32C   = "x-cocok-crc32c"
	metaToken    = "x-cocok-token"
)

// detMarshal produces canonical deterministic protobuf wire bytes (sorting map keys)
// so client and server CRC32C checksums always agree even when messages contain maps.
var detMarshal = proto.MarshalOptions{Deterministic: true}

// FaultInjector allows controlled failure injection for demonstrations and testing (PRD 5.4).
type FaultInjector struct {
	mu               sync.Mutex
	dropNextResponse map[string]int           // method -> remaining responses to drop after execution
	delayByMethod    map[string]time.Duration // method -> artificial server delay
	corruptNextCRC   map[string]int           // method -> remaining responses with corrupted CRC
}

// NewFaultInjector creates an idle FaultInjector.
func NewFaultInjector() *FaultInjector {
	return &FaultInjector{
		dropNextResponse: make(map[string]int),
		delayByMethod:    make(map[string]time.Duration),
		corruptNextCRC:   make(map[string]int),
	}
}

// DropNextResponses instructs the server to execute the handler for fullMethod and then
// drop (return Unavailable) the response n times, simulating a lost reply (Demo 7).
func (f *FaultInjector) DropNextResponses(fullMethod string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropNextResponse[fullMethod] = n
}

// SetDelay sets an artificial delay for fullMethod.
func (f *FaultInjector) SetDelay(fullMethod string, d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if d <= 0 {
		delete(f.delayByMethod, fullMethod)
	} else {
		f.delayByMethod[fullMethod] = d
	}
}

// CorruptNextCRC causes the next n responses of fullMethod to fail CRC32C check.
func (f *FaultInjector) CorruptNextCRC(fullMethod string, n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.corruptNextCRC[fullMethod] = n
}

func (f *FaultInjector) takeDrop(fullMethod string) bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.dropNextResponse[fullMethod]; n > 0 {
		f.dropNextResponse[fullMethod] = n - 1
		return true
	}
	return false
}

func (f *FaultInjector) delay(fullMethod string) time.Duration {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.delayByMethod[fullMethod]
}

func (f *FaultInjector) takeCorruptCRC(fullMethod string) bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.corruptNextCRC[fullMethod]; n > 0 {
		f.corruptNextCRC[fullMethod] = n - 1
		return true
	}
	return false
}

// DuplicateTable caches responses for at-most-once RPCs, bounded by TTL and capacity.
type DuplicateTable struct {
	mu      sync.Mutex
	maxSize int
	ttl     time.Duration
	entries map[string]*list.Element
	order   *list.List
	nowFn   func() time.Time
}

type dupRecord struct {
	key       string
	payload   []byte
	errCode   codes.Code
	errMsg    string
	expiresAt time.Time
}

// NewDuplicateTable constructs a bounded TTL duplicate-filtering table.
func NewDuplicateTable(maxSize int, ttl time.Duration) *DuplicateTable {
	if maxSize < 1 {
		maxSize = 1024
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &DuplicateTable{
		maxSize: maxSize,
		ttl:     ttl,
		entries: make(map[string]*list.Element, maxSize),
		order:   list.New(),
		nowFn:   time.Now,
	}
}

func (d *DuplicateTable) get(key string) (*dupRecord, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	elem, ok := d.entries[key]
	if !ok {
		return nil, false
	}
	rec := elem.Value.(*dupRecord)
	if d.nowFn().After(rec.expiresAt) {
		d.order.Remove(elem)
		delete(d.entries, key)
		return nil, false
	}
	d.order.MoveToFront(elem)
	return rec, true
}

func (d *DuplicateTable) put(rec *dupRecord) {
	d.mu.Lock()
	defer d.mu.Unlock()
	rec.expiresAt = d.nowFn().Add(d.ttl)
	if elem, ok := d.entries[rec.key]; ok {
		elem.Value = rec
		d.order.MoveToFront(elem)
		return
	}
	for d.order.Len() >= d.maxSize {
		back := d.order.Back()
		if back == nil {
			break
		}
		old := back.Value.(*dupRecord)
		d.order.Remove(back)
		delete(d.entries, old.key)
	}
	elem := d.order.PushFront(rec)
	d.entries[rec.key] = elem
}

// ServerConfig configures the server-side RPC interceptor chain.
type ServerConfig struct {
	NodeID      string
	Lamport     *cocoksync.LamportClock
	VectorClock *cocoksync.VectorClock
	SharedToken string
	DupTable    *DuplicateTable
	Logger      *slog.Logger
	Faults      *FaultInjector
}

// UnaryServerInterceptor returns the server-side Chain-of-Responsibility interceptor:
// token auth -> clock witness -> CRC32C verify -> duplicate filter (at-most-once) -> handler -> reply store & CRC32C attach.
func UnaryServerInterceptor(cfg ServerConfig) grpc.UnaryServerInterceptor {
	if cfg.Lamport == nil {
		cfg.Lamport = &cocoksync.LamportClock{}
	}
	if cfg.VectorClock == nil {
		cfg.VectorClock = cocoksync.NewVectorClock(cfg.NodeID)
	}
	if cfg.DupTable == nil {
		cfg.DupTable = NewDuplicateTable(4096, 5*time.Minute)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)

		// 1. Optional shared token verification
		if cfg.SharedToken != "" {
			tokens := md.Get(metaToken)
			if len(tokens) == 0 || tokens[0] != cfg.SharedToken {
				return nil, status.Error(codes.Unauthenticated, "invalid or missing shared RPC token")
			}
		}

		// 2. Logical clock witnessing (Lamport + Vector clock)
		var remoteLamport uint64
		if vals := md.Get(metaLamport); len(vals) > 0 {
			remoteLamport, _ = strconv.ParseUint(vals[0], 10, 64)
		}
		localLamport := cfg.Lamport.Witness(remoteLamport)

		var remoteVC map[string]uint64
		if vals := md.Get(metaVClock); len(vals) > 0 {
			remoteVC = cocoksync.ParseVectorClock(vals[0])
		}
		localVC := cfg.VectorClock.Witness(remoteVC)

		// 3. End-to-end CRC32C verification on request payload
		if vals := md.Get(metaCRC32C); len(vals) > 0 {
			if msg, ok := req.(proto.Message); ok {
				expected, err := strconv.ParseUint(vals[0], 10, 32)
				if err != nil {
					return nil, status.Error(codes.InvalidArgument, "malformed crc32c header")
				}
				raw, err := detMarshal.Marshal(msg)
				if err == nil {
					if err := wire.VerifyCRC32C(raw, uint32(expected)); err != nil {
						return nil, status.Error(codes.DataLoss, "request CRC32C checksum mismatch")
					}
				}
			}
		}

		// 4. Artificial delay fault injection
		if d := cfg.Faults.delay(info.FullMethod); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			}
		}

		// 5. Duplicate filtering for AtMostOnce methods
		sem, _ := LookupSemantics(info.FullMethod)
		clientID := firstMeta(md, metaClientID)
		seq := firstMeta(md, metaSeq)
		dupKey := ""
		if sem == AtMostOnce && clientID != "" && seq != "" {
			dupKey = fmt.Sprintf("%s|%s|%s", clientID, info.FullMethod, seq)
			if rec, found := cfg.DupTable.get(dupKey); found {
				cfg.Logger.Debug("rpc duplicate replay",
					"node", cfg.NodeID,
					"method", info.FullMethod,
					"client_id", clientID,
					"seq", seq,
					"lamport", localLamport,
				)
				if rec.errCode != codes.OK {
					return nil, status.Error(rec.errCode, rec.errMsg)
				}
				// Reconstruct empty response of the handler's concrete type by unmarshaling stored bytes.
				// We store a fresh proto message instance via handler's response type if needed, or we store proto.Message clone.
				if rec.payload != nil {
					if resp, ok := cloneAndUnmarshal(req, info, rec.payload); ok {
						attachReplyHeaders(ctx, cfg.Lamport.Tick(), cfg.VectorClock.Tick(), rec.payload, cfg.Faults.takeCorruptCRC(info.FullMethod))
						return resp, nil
					}
				}
			}
		}

		cfg.Logger.Debug("rpc server handle",
			"node", cfg.NodeID,
			"method", info.FullMethod,
			"semantics", sem.String(),
			"client_id", clientID,
			"seq", seq,
			"lamport", localLamport,
			"vclock", cocoksync.FormatVectorClock(localVC),
		)

		// 6. Execute actual RPC handler
		resp, err := handler(ctx, req)

		var respBytes []byte
		if err == nil {
			if msg, ok := resp.(proto.Message); ok {
				respBytes, _ = detMarshal.Marshal(msg)
			}
		}

		// 7. Store reply in duplicate table for AtMostOnce before response transmission
		if dupKey != "" {
			rec := &dupRecord{key: dupKey, payload: respBytes}
			if err != nil {
				st := status.Convert(err)
				rec.errCode = st.Code()
				rec.errMsg = st.Message()
			} else {
				rec.errCode = codes.OK
			}
			cfg.DupTable.put(rec)
		}

		// 8. Simulated dropped response (omission failure after server execution)
		if cfg.Faults.takeDrop(info.FullMethod) {
			cfg.Logger.Warn("rpc fault-injected response drop",
				"node", cfg.NodeID,
				"method", info.FullMethod,
				"lamport", cfg.Lamport.Now(),
			)
			return nil, status.Error(codes.Unavailable, "injected omission: response dropped")
		}

		// 9. Attach server logical clocks & CRC32C response checksum
		replyLamport := cfg.Lamport.Tick()
		replyVC := cfg.VectorClock.Tick()
		attachReplyHeaders(ctx, replyLamport, replyVC, respBytes, cfg.Faults.takeCorruptCRC(info.FullMethod))
		return resp, err
	}
}

func attachReplyHeaders(ctx context.Context, lamport uint64, vc map[string]uint64, respBytes []byte, corruptCRC bool) {
	sum := wire.ChecksumCRC32C(respBytes)
	if corruptCRC {
		sum ^= 0xffffffff
	}
	_ = grpc.SetHeader(ctx, metadata.Pairs(
		metaLamport, strconv.FormatUint(lamport, 10),
		metaVClock, cocoksync.FormatVectorClock(vc),
		metaCRC32C, strconv.FormatUint(uint64(sum), 10),
	))
}

// responseRegistry maps full method names to factory functions creating an empty response proto.Message
// so duplicate table replays can unmarshal stored bytes without storing non-serializable pointers.
var (
	respFactoryMu sync.RWMutex
	respFactories = map[string]func() proto.Message{}
)

// RegisterResponseFactory registers a response constructor for a gRPC method.
func RegisterResponseFactory(fullMethod string, fn func() proto.Message) {
	respFactoryMu.Lock()
	defer respFactoryMu.Unlock()
	respFactories[fullMethod] = fn
}

func cloneAndUnmarshal(_ any, info *grpc.UnaryServerInfo, data []byte) (proto.Message, bool) {
	respFactoryMu.RLock()
	fn, ok := respFactories[info.FullMethod]
	respFactoryMu.RUnlock()
	if !ok {
		return nil, false
	}
	msg := fn()
	if err := proto.Unmarshal(data, msg); err != nil {
		return nil, false
	}
	return msg, true
}

func firstMeta(md metadata.MD, key string) string {
	vals := md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

// ClientConfig configures the client-side RPC interceptor chain.
type ClientConfig struct {
	ClientID       string
	Lamport        *cocoksync.LamportClock
	VectorClock    *cocoksync.VectorClock
	SharedToken    string
	DefaultTimeout time.Duration
	MaxRetries     int
	BaseBackoff    time.Duration
	Logger         *slog.Logger
}

// ClientInterceptor provides sequence generation and Chain-of-Responsibility invocation.
type ClientInterceptor struct {
	cfg ClientConfig
	seq atomic.Uint64
}

// NewClientInterceptor creates a ClientInterceptor with sensible defaults.
func NewClientInterceptor(cfg ClientConfig) *ClientInterceptor {
	if cfg.Lamport == nil {
		cfg.Lamport = &cocoksync.LamportClock{}
	}
	if cfg.VectorClock == nil {
		cfg.VectorClock = cocoksync.NewVectorClock(cfg.ClientID)
	}
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = 5 * time.Second
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 25 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &ClientInterceptor{cfg: cfg}
}

// Unary returns a grpc.UnaryClientInterceptor enforcing deadlines, sequence numbers,
// Lamport/Vector clocks, CRC32C verification, and retry with exponential backoff.
func (c *ClientInterceptor) Unary() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		seq := c.seq.Add(1)
		var reqSum uint32
		if msg, ok := req.(proto.Message); ok {
			raw, err := detMarshal.Marshal(msg)
			if err == nil {
				reqSum = wire.ChecksumCRC32C(raw)
			}
		}

		var lastErr error
		for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
			if attempt > 0 {
				backoff := c.cfg.BaseBackoff << (attempt - 1)
				select {
				case <-time.After(backoff):
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			lClock := c.cfg.Lamport.Tick()
			vc := c.cfg.VectorClock.Tick()

			pairs := []string{
				metaClientID, c.cfg.ClientID,
				metaSeq, strconv.FormatUint(seq, 10),
				metaLamport, strconv.FormatUint(lClock, 10),
				metaVClock, cocoksync.FormatVectorClock(vc),
				metaCRC32C, strconv.FormatUint(uint64(reqSum), 10),
			}
			if c.cfg.SharedToken != "" {
				pairs = append(pairs, metaToken, c.cfg.SharedToken)
			}

			callCtx := metadata.AppendToOutgoingContext(ctx, pairs...)
			var cancel context.CancelFunc
			if _, hasDeadline := callCtx.Deadline(); !hasDeadline {
				callCtx, cancel = context.WithTimeout(callCtx, c.cfg.DefaultTimeout)
			}

			var headerMD metadata.MD
			callOpts := append([]grpc.CallOption{}, opts...)
			callOpts = append(callOpts, grpc.Header(&headerMD))

			err := invoker(callCtx, method, req, reply, cc, callOpts...)
			if cancel != nil {
				cancel()
			}

			// Witness reply logical clocks if received
			if vals := headerMD.Get(metaLamport); len(vals) > 0 {
				if rLamport, perr := strconv.ParseUint(vals[0], 10, 64); perr == nil {
					c.cfg.Lamport.Witness(rLamport)
				}
			}
			if vals := headerMD.Get(metaVClock); len(vals) > 0 {
				c.cfg.VectorClock.Witness(cocoksync.ParseVectorClock(vals[0]))
			}

			if err == nil {
				// Verify response CRC32C
				if vals := headerMD.Get(metaCRC32C); len(vals) > 0 {
					if msg, ok := reply.(proto.Message); ok {
						expected, perr := strconv.ParseUint(vals[0], 10, 32)
						if perr == nil {
							raw, merr := detMarshal.Marshal(msg)
							if merr == nil && wire.VerifyCRC32C(raw, uint32(expected)) != nil {
								lastErr = status.Error(codes.DataLoss, "response CRC32C checksum mismatch")
								continue
							}
						}
					}
				}
				return nil
			}

			lastErr = err
			st := status.Convert(err)
			// Only retry transient/omission/corruption errors
			switch st.Code() {
			case codes.Unavailable, codes.DeadlineExceeded, codes.DataLoss, codes.Aborted:
				continue
			default:
				return err
			}
		}
		return lastErr
	}
}

// Dial creates a gRPC ClientConn configured with COCOK's client interceptor chain.
func Dial(target string, cfg ClientConfig) (*grpc.ClientConn, error) {
	ci := NewClientInterceptor(cfg)
	return grpc.NewClient(
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(ci.Unary()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)),
	)
}
