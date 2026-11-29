package raft

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// Peer is how one node sends RPCs to another. Raft only uses this interface,
// so tests (and later the fault-injection harness) can replace the real
// network with a fake one that drops, delays, or partitions messages.
type Peer interface {
	AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error)
	RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error)
}

const (
	dialTimeout = 100 * time.Millisecond
	rpcTimeout  = 200 * time.Millisecond
)

// TCPPeer reaches another node over TCP using Go's net/rpc package.
// It keeps one connection open and redials after any failure.
type TCPPeer struct {
	addr string

	mu     sync.Mutex
	client *rpc.Client // nil until the first call, and after any failure
}

// NewTCPPeer returns a Peer for the node listening at addr. It does not
// connect until the first RPC.
func NewTCPPeer(addr string) *TCPPeer {
	return &TCPPeer{addr: addr}
}

// AppendEntries sends one AppendEntries RPC.
func (p *TCPPeer) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	reply := &AppendEntriesReply{}
	if err := p.call("Raft.AppendEntries", args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

// RequestVote sends one RequestVote RPC.
func (p *TCPPeer) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	reply := &RequestVoteReply{}
	if err := p.call("Raft.RequestVote", args, reply); err != nil {
		return nil, err
	}
	return reply, nil
}

// Close drops the connection, if any.
func (p *TCPPeer) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		p.client.Close()
		p.client = nil
	}
}

// call sends one RPC and waits at most rpcTimeout for the answer. A crashed
// node never answers, so without a timeout the caller would wait forever.
func (p *TCPPeer) call(method string, args, reply any) error {
	client, err := p.connect()
	if err != nil {
		return err
	}
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			p.dropClient(client)
		}
		return call.Error
	case <-time.After(rpcTimeout):
		p.dropClient(client)
		return fmt.Errorf("raft: rpc %s to %s timed out", method, p.addr)
	}
}

func (p *TCPPeer) connect() (*rpc.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		return p.client, nil
	}
	conn, err := net.DialTimeout("tcp", p.addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	p.client = rpc.NewClient(conn)
	return p.client, nil
}

// dropClient closes a connection that failed, so the next call redials.
func (p *TCPPeer) dropClient(c *rpc.Client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client == c {
		p.client = nil
	}
	c.Close()
}

// Listener accepts Raft RPCs from other nodes over TCP.
type Listener struct {
	ln net.Listener

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

// Listen starts accepting Raft RPCs for rf on addr (host:port).
func Listen(addr string, rf *Raft) (*Listener, error) {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &rpcHandler{rf: rf}); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	l := &Listener{ln: ln, conns: make(map[net.Conn]struct{})}
	go l.serve(server)
	return l, nil
}

func (l *Listener) serve(server *rpc.Server) {
	for {
		conn, err := l.ln.Accept()
		if err != nil {
			return // the listener was closed
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			conn.Close()
			return
		}
		l.conns[conn] = struct{}{}
		l.mu.Unlock()

		go func() {
			server.ServeConn(conn) // handles RPCs on conn until it closes
			l.mu.Lock()
			delete(l.conns, conn)
			l.mu.Unlock()
		}()
	}
}

// Close stops accepting RPCs and cuts every open connection, so the node goes
// silent the way a crashed machine would.
func (l *Listener) Close() error {
	l.mu.Lock()
	l.closed = true
	for conn := range l.conns {
		conn.Close()
	}
	l.mu.Unlock()
	return l.ln.Close()
}

// rpcHandler is what net/rpc sees. It exposes only the RPC methods, not the
// rest of Raft's API.
type rpcHandler struct{ rf *Raft }

func (h *rpcHandler) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	return h.rf.AppendEntries(args, reply)
}

func (h *rpcHandler) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	return h.rf.RequestVote(args, reply)
}
