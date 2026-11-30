// Package mpi implements an MPI-style message passing library in pure Go (no CGO/OpenMPI).
// It provides isolated communicators per (job_id, attempt), non-blocking point-to-point
// operations (Isend, Irecv, Wait, WaitAll), pluggable transports (InProcess and gRPC),
// and collective primitives (Bcast, Scatter, Alltoall, Gather, Reduce, Barrier) built on Isend/Irecv.
package mpi

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/cocok/cocok/internal/wire"
)

const (
	// AnySource matches incoming messages from any rank (used by Irecv if needed).
	AnySource = -1
	// AnyTag matches incoming messages with any tag.
	AnyTag = -1
)

var (
	ErrRankOutOfRange = errors.New("mpi: rank out of range")
	ErrAttemptClosed  = errors.New("mpi: communicator closed")
)

// Transport delivers point-to-point MPI envelopes across ranks.
type Transport interface {
	Send(ctx context.Context, env Envelope) error
}

// Envelope is a self-contained message routed to a specific (JobID, Attempt, DstRank).
type Envelope struct {
	JobID   string
	Attempt int32
	SrcRank int
	DstRank int
	Tag     int
	Seq     uint64
	Payload []byte
}

// Request represents an in-flight non-blocking Isend or Irecv operation.
type Request struct {
	done chan struct{}
	data []byte
	err  error
}

// Wait blocks until the non-blocking request finishes or ctx is canceled.
func (r *Request) Wait(ctx context.Context) ([]byte, error) {
	select {
	case <-r.done:
		return r.data, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WaitAll waits for all requests to complete.
func WaitAll(ctx context.Context, reqs []*Request) error {
	for _, r := range reqs {
		if _, err := r.Wait(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Mailbox routes incoming messages for a specific (JobID, Attempt, Rank),
// ensuring failed attempts cannot leak messages into retries (PRD 6).
type Mailbox struct {
	mu      sync.Mutex
	closed  bool
	pending []Envelope
	waiters []*recvWaiter
}

type recvWaiter struct {
	srcRank int
	tag     int
	ch      chan Envelope
}

// NewMailbox creates an isolated incoming message queue for one rank's attempt.
func NewMailbox() *Mailbox {
	return &Mailbox{}
}

// Deliver enqueues an incoming envelope, waking a matching pending Irecv waiter if any.
func (m *Mailbox) Deliver(env Envelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrAttemptClosed
	}
	for i, w := range m.waiters {
		if matches(env, w.srcRank, w.tag) {
			m.waiters = append(m.waiters[:i], m.waiters[i+1:]...)
			w.ch <- env
			return nil
		}
	}
	m.pending = append(m.pending, env)
	return nil
}

// Close closes the mailbox and unblocks any waiting receives.
func (m *Mailbox) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for _, w := range m.waiters {
		close(w.ch)
	}
	m.waiters = nil
	m.pending = nil
}

func (m *Mailbox) postRecv(srcRank, tag int) (chan Envelope, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		ch := make(chan Envelope)
		close(ch)
		return ch, true
	}
	for i, env := range m.pending {
		if matches(env, srcRank, tag) {
			m.pending = append(m.pending[:i], m.pending[i+1:]...)
			ch := make(chan Envelope, 1)
			ch <- env
			return ch, false
		}
	}
	ch := make(chan Envelope, 1)
	m.waiters = append(m.waiters, &recvWaiter{srcRank: srcRank, tag: tag, ch: ch})
	return ch, false
}

func matches(env Envelope, srcRank, tag int) bool {
	if srcRank != AnySource && env.SrcRank != srcRank {
		return false
	}
	if tag != AnyTag && env.Tag != tag {
		return false
	}
	return true
}

// InProcessBus routes MPI messages across in-memory mailboxes for `local` mode and tests.
type InProcessBus struct {
	mu        sync.RWMutex
	mailboxes map[string]*Mailbox // key: jobID|attempt|rank
}

// NewInProcessBus creates a shared in-process MPI routing bus.
func NewInProcessBus() *InProcessBus {
	return &InProcessBus{
		mailboxes: make(map[string]*Mailbox),
	}
}

func busKey(jobID string, attempt int32, rank int) string {
	return fmt.Sprintf("%s|%d|%d", jobID, attempt, rank)
}

// Register creates and returns the isolated Mailbox for (jobID, attempt, rank).
func (b *InProcessBus) Register(jobID string, attempt int32, rank int) *Mailbox {
	b.mu.Lock()
	defer b.mu.Unlock()
	mb := NewMailbox()
	b.mailboxes[busKey(jobID, attempt, rank)] = mb
	return mb
}

// Unregister closes and removes the Mailbox for (jobID, attempt, rank).
func (b *InProcessBus) Unregister(jobID string, attempt int32, rank int) {
	b.mu.Lock()
	k := busKey(jobID, attempt, rank)
	mb := b.mailboxes[k]
	delete(b.mailboxes, k)
	b.mu.Unlock()
	if mb != nil {
		mb.Close()
	}
}

// Send delivers an envelope directly to the target rank's mailbox.
func (b *InProcessBus) Send(_ context.Context, env Envelope) error {
	b.mu.RLock()
	mb := b.mailboxes[busKey(env.JobID, env.Attempt, env.DstRank)]
	b.mu.RUnlock()
	if mb == nil {
		return fmt.Errorf("mpi: target rank %d not registered for job %s attempt %d", env.DstRank, env.JobID, env.Attempt)
	}
	return mb.Deliver(env)
}

// Communicator provides MPI operations for one rank within a specific (JobID, Attempt).
type Communicator struct {
	jobID     string
	attempt   int32
	rank      int
	worldSize int
	transport Transport
	inbox     *Mailbox
	seq       atomic.Uint64
	collTag   atomic.Int32
}

// NewCommunicator creates a rank communicator bound to an isolated attempt mailbox.
func NewCommunicator(jobID string, attempt int32, rank, worldSize int, transport Transport, inbox *Mailbox) *Communicator {
	c := &Communicator{
		jobID:     jobID,
		attempt:   attempt,
		rank:      rank,
		worldSize: worldSize,
		transport: transport,
		inbox:     inbox,
	}
	c.collTag.Store(10000)
	return c
}

func (c *Communicator) Rank() int        { return c.rank }
func (c *Communicator) Size() int        { return c.worldSize }
func (c *Communicator) JobID() string    { return c.jobID }
func (c *Communicator) Attempt() int32   { return c.attempt }
func (c *Communicator) Inbox() *Mailbox  { return c.inbox }

// Isend initiates a non-blocking send of data to dstRank with tag.
func (c *Communicator) Isend(ctx context.Context, dstRank, tag int, data []byte) *Request {
	req := &Request{done: make(chan struct{})}
	if dstRank < 0 || dstRank >= c.worldSize {
		req.err = ErrRankOutOfRange
		close(req.done)
		return req
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	env := Envelope{
		JobID:   c.jobID,
		Attempt: c.attempt,
		SrcRank: c.rank,
		DstRank: dstRank,
		Tag:     tag,
		Seq:     c.seq.Add(1),
		Payload: cp,
	}
	go func() {
		defer close(req.done)
		if dstRank == c.rank {
			req.err = c.inbox.Deliver(env)
			return
		}
		req.err = c.transport.Send(ctx, env)
	}()
	return req
}

// Irecv initiates a non-blocking receive from srcRank with tag.
func (c *Communicator) Irecv(ctx context.Context, srcRank, tag int) *Request {
	req := &Request{done: make(chan struct{})}
	if srcRank != AnySource && (srcRank < 0 || srcRank >= c.worldSize) {
		req.err = ErrRankOutOfRange
		close(req.done)
		return req
	}
	ch, closed := c.inbox.postRecv(srcRank, tag)
	if closed {
		req.err = ErrAttemptClosed
		close(req.done)
		return req
	}
	go func() {
		defer close(req.done)
		select {
		case env, ok := <-ch:
			if !ok {
				req.err = ErrAttemptClosed
				return
			}
			req.data = env.Payload
		case <-ctx.Done():
			req.err = ctx.Err()
		}
	}()
	return req
}

func (c *Communicator) nextCollectiveTag() int {
	return int(c.collTag.Add(1))
}

// Bcast broadcasts data from root to all ranks in the communicator (built on Isend/Irecv).
func (c *Communicator) Bcast(ctx context.Context, root int, data []byte) ([]byte, error) {
	if root < 0 || root >= c.worldSize {
		return nil, ErrRankOutOfRange
	}
	tag := c.nextCollectiveTag()
	if c.rank == root {
		cp := make([]byte, len(data))
		copy(cp, data)
		reqs := make([]*Request, 0, c.worldSize-1)
		for r := 0; r < c.worldSize; r++ {
			if r == root {
				continue
			}
			reqs = append(reqs, c.Isend(ctx, r, tag, cp))
		}
		if err := WaitAll(ctx, reqs); err != nil {
			return nil, err
		}
		return cp, nil
	}
	return c.Irecv(ctx, root, tag).Wait(ctx)
}

// Scatter distributes chunks[r] from root to rank r (built on Isend/Irecv).
func (c *Communicator) Scatter(ctx context.Context, root int, chunks [][]byte) ([]byte, error) {
	if root < 0 || root >= c.worldSize {
		return nil, ErrRankOutOfRange
	}
	tag := c.nextCollectiveTag()
	if c.rank == root {
		if len(chunks) != c.worldSize {
			return nil, fmt.Errorf("mpi: scatter expects %d chunks, got %d", c.worldSize, len(chunks))
		}
		reqs := make([]*Request, 0, c.worldSize-1)
		for r := 0; r < c.worldSize; r++ {
			if r == root {
				continue
			}
			reqs = append(reqs, c.Isend(ctx, r, tag, chunks[r]))
		}
		if err := WaitAll(ctx, reqs); err != nil {
			return nil, err
		}
		cp := make([]byte, len(chunks[root]))
		copy(cp, chunks[root])
		return cp, nil
	}
	return c.Irecv(ctx, root, tag).Wait(ctx)
}

// Gather collects data from all ranks to root (built on Isend/Irecv).
func (c *Communicator) Gather(ctx context.Context, root int, data []byte) ([][]byte, error) {
	if root < 0 || root >= c.worldSize {
		return nil, ErrRankOutOfRange
	}
	tag := c.nextCollectiveTag()
	if c.rank == root {
		out := make([][]byte, c.worldSize)
		cp := make([]byte, len(data))
		copy(cp, data)
		out[root] = cp

		reqs := make([]*Request, 0, c.worldSize-1)
		ranks := make([]int, 0, c.worldSize-1)
		for r := 0; r < c.worldSize; r++ {
			if r == root {
				continue
			}
			reqs = append(reqs, c.Irecv(ctx, r, tag))
			ranks = append(ranks, r)
		}
		for i, req := range reqs {
			b, err := req.Wait(ctx)
			if err != nil {
				return nil, err
			}
			out[ranks[i]] = b
		}
		return out, nil
	}
	_, err := c.Isend(ctx, root, tag, data).Wait(ctx)
	return nil, err
}

// Alltoall exchanges distinct chunks between every pair of ranks (built on Isend/Irecv).
// Used for MapReduce hash-partitioned shuffle (PRD 6, 7.1).
func (c *Communicator) Alltoall(ctx context.Context, sendChunks [][]byte) ([][]byte, error) {
	if len(sendChunks) != c.worldSize {
		return nil, fmt.Errorf("mpi: alltoall expects %d chunks, got %d", c.worldSize, len(sendChunks))
	}
	tag := c.nextCollectiveTag()
	out := make([][]byte, c.worldSize)
	out[c.rank] = append([]byte(nil), sendChunks[c.rank]...)

	recvReqs := make([]*Request, 0, c.worldSize-1)
	recvRanks := make([]int, 0, c.worldSize-1)
	sendReqs := make([]*Request, 0, c.worldSize-1)

	// Post all non-blocking receives first, then sends, avoiding deadlock.
	for r := 0; r < c.worldSize; r++ {
		if r == c.rank {
			continue
		}
		recvReqs = append(recvReqs, c.Irecv(ctx, r, tag))
		recvRanks = append(recvRanks, r)
	}
	for r := 0; r < c.worldSize; r++ {
		if r == c.rank {
			continue
		}
		sendReqs = append(sendReqs, c.Isend(ctx, r, tag, sendChunks[r]))
	}

	if err := WaitAll(ctx, sendReqs); err != nil {
		return nil, err
	}
	for i, req := range recvReqs {
		b, err := req.Wait(ctx)
		if err != nil {
			return nil, err
		}
		out[recvRanks[i]] = b
	}
	return out, nil
}

// ReduceOp defines reduction operations for Reduce.
type ReduceOp int

const (
	OpSum ReduceOp = iota
	OpMin
	OpMax
)

// ReduceInt64 reduces a slice of int64 values across all ranks onto root using op.
func (c *Communicator) ReduceInt64(ctx context.Context, root int, local []int64, op ReduceOp) ([]int64, error) {
	encoded := wire.EncodeInt64s(local)
	gathered, err := c.Gather(ctx, root, encoded)
	if err != nil {
		return nil, err
	}
	if c.rank != root {
		return nil, nil
	}
	acc := make([]int64, len(local))
	copy(acc, local)
	for r, raw := range gathered {
		if r == root {
			continue
		}
		vals, err := wire.DecodeInt64s(raw)
		if err != nil {
			return nil, err
		}
		if len(vals) != len(acc) {
			return nil, fmt.Errorf("mpi: reduce length mismatch from rank %d", r)
		}
		for i, v := range vals {
			switch op {
			case OpSum:
				acc[i] += v
			case OpMin:
				if v < acc[i] {
					acc[i] = v
				}
			case OpMax:
				if v > acc[i] {
					acc[i] = v
				}
			}
		}
	}
	return acc, nil
}

// Barrier synchronizes all ranks in the communicator using Gather+Bcast over Isend/Irecv.
func (c *Communicator) Barrier(ctx context.Context) error {
	if _, err := c.Gather(ctx, 0, []byte{1}); err != nil {
		return err
	}
	_, err := c.Bcast(ctx, 0, []byte{1})
	return err
}
