package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	pb "github.com/krishnaa03/helios/proto/heliospb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const leaderHeader = "helios-leader"

type Options struct {
	Timeout        time.Duration
	AttemptTimeout time.Duration
}

type Client struct {
	addrs   []string
	opts    Options
	id      uint64
	writeMu sync.Mutex
	seq     uint64
	mu      sync.Mutex
	conns   map[string]*grpc.ClientConn
	leader  string
	next    int
}

func New(addrs []string, opts Options) *Client {
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.AttemptTimeout == 0 {
		opts.AttemptTimeout = time.Second
	}
	return &Client{addrs: addrs, opts: opts, id: rand.Uint64() | 1, conns: map[string]*grpc.ClientConn{}, next: rand.IntN(len(addrs))}
}

func (c *Client) ID() uint64 {
	return c.id
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	for _, conn := range c.conns {
		errs = append(errs, conn.Close())
	}
	return errors.Join(errs...)
}

func (c *Client) Get(ctx context.Context, key []byte) (*pb.GetResponse, error) {
	return call(ctx, c, func(ctx context.Context, kv pb.KVClient, opts ...grpc.CallOption) (*pb.GetResponse, error) {
		return kv.Get(ctx, &pb.GetRequest{Key: key}, opts...)
	})
}

func (c *Client) Range(ctx context.Context, req *pb.RangeRequest) (*pb.RangeResponse, error) {
	return call(ctx, c, func(ctx context.Context, kv pb.KVClient, opts ...grpc.CallOption) (*pb.RangeResponse, error) {
		return kv.Range(ctx, req, opts...)
	})
}

func (c *Client) Put(ctx context.Context, key, value []byte) (*pb.PutResponse, error) {
	return write(ctx, c, func(ctx context.Context, kv pb.KVClient, s *pb.Session, opts ...grpc.CallOption) (*pb.PutResponse, error) {
		return kv.Put(ctx, &pb.PutRequest{Session: s, Key: key, Value: value}, opts...)
	})
}

func (c *Client) Delete(ctx context.Context, key []byte) (*pb.DeleteResponse, error) {
	return write(ctx, c, func(ctx context.Context, kv pb.KVClient, s *pb.Session, opts ...grpc.CallOption) (*pb.DeleteResponse, error) {
		return kv.Delete(ctx, &pb.DeleteRequest{Session: s, Key: key}, opts...)
	})
}

func (c *Client) Txn(ctx context.Context, req *pb.TxnRequest) (*pb.TxnResponse, error) {
	return write(ctx, c, func(ctx context.Context, kv pb.KVClient, s *pb.Session, opts ...grpc.CallOption) (*pb.TxnResponse, error) {
		req.Session = s
		return kv.Txn(ctx, req, opts...)
	})
}

func (c *Client) Status(ctx context.Context, addr string) (*pb.StatusResponse, error) {
	return pb.NewKVClient(c.conn(addr)).Status(ctx, &pb.StatusRequest{})
}

type rpc[T any] func(ctx context.Context, kv pb.KVClient, opts ...grpc.CallOption) (T, error)

type writeRPC[T any] func(ctx context.Context, kv pb.KVClient, s *pb.Session, opts ...grpc.CallOption) (T, error)

func write[T any](ctx context.Context, c *Client, fn writeRPC[T]) (T, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.seq++
	session := &pb.Session{ClientId: c.id, Seq: c.seq}
	return call(ctx, c, func(ctx context.Context, kv pb.KVClient, opts ...grpc.CallOption) (T, error) {
		return fn(ctx, kv, session, opts...)
	})
}

func call[T any](ctx context.Context, c *Client, fn rpc[T]) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.Timeout)
	defer cancel()
	backoff := 10 * time.Millisecond
	for {
		addr := c.target()
		var trailer metadata.MD
		attempt, done := context.WithTimeout(ctx, c.opts.AttemptTimeout)
		resp, err := fn(attempt, pb.NewKVClient(c.conn(addr)), grpc.Trailer(&trailer))
		done()
		if err == nil {
			c.follow(addr)
			return resp, nil
		}
		if !retryable(err) || ctx.Err() != nil {
			return resp, err
		}
		if hint := trailer.Get(leaderHeader); len(hint) > 0 && hint[0] != "" && hint[0] != addr {
			c.follow(hint[0])
			continue
		}
		c.skip(addr)
		if !sleep(ctx, rand.N(backoff)+time.Millisecond) {
			return resp, err
		}
		backoff = min(backoff*2, time.Second)
	}
}

func retryable(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted, codes.Canceled:
		return true
	}
	return false
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *Client) target() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	return c.addrs[c.next%len(c.addrs)]
}

func (c *Client) follow(addr string) {
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

func (c *Client) skip(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader == addr {
		c.leader = ""
	}
	if c.addrs[c.next%len(c.addrs)] == addr {
		c.next++
	}
}

func (c *Client) conn(addr string) *grpc.ClientConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conn, ok := c.conns[addr]; ok {
		return conn
	}
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithSharedWriteBuffer(true),
		grpc.WithReadBufferSize(4<<10),
		grpc.WithInitialWindowSize(1<<20),
		grpc.WithInitialConnWindowSize(1<<20),
	)
	if err != nil {
		panic(err)
	}
	c.conns[addr] = conn
	return conn
}
