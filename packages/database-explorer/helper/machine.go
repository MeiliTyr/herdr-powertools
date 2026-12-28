package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"
)

// A connection to a port on another machine's own 127.0.0.1, through the ssh of the
// person's configuration. The password and the SQL stay out of process arguments there.
// The driver has one end of a net.Pipe: unlike an os.Pipe it has deadlines on Windows too.
type tunnel struct {
	net.Conn
	ctx     context.Context
	ssh     *os.Process
	reader  *bufio.Reader
	machine string
	said    bytes.Buffer
	ended   chan struct{}
}

func dialMachine(ctx context.Context, machine string, port int) (*tunnel, error) {
	// An open master connection is reused, but this one never becomes the master: other
	// sessions would then end with it.
	cmd := exec.Command("ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=no", "-o", "ConnectTimeout=8",
		"-W", fmt.Sprintf("127.0.0.1:%d", port), "--", machine)
	near, far := net.Pipe()
	t := &tunnel{Conn: near, ctx: ctx, reader: bufio.NewReader(near), machine: machine, ended: make(chan struct{})}
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = &t.said
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	t.ssh = cmd.Process
	go func() {
		io.Copy(in, far)
		in.Close()
	}()
	go func() {
		io.Copy(far, out)
		// ssh can wait for the end of its input after the server has closed the connection.
		in.Close()
		cmd.Wait()
		close(t.ended)
		far.Close()
	}()
	return t, nil
}

// What ssh said, in place of the closed pipe that a refused login or port leaves.
func (t *tunnel) reason(err error) error {
	if err != io.EOF && err != io.ErrClosedPipe {
		return err
	}
	select {
	case <-t.ended:
	default:
		return err
	}
	lines := strings.FieldsFunc(t.said.String(), func(r rune) bool { return r == '\r' || r == '\n' })
	if len(lines) == 0 {
		return err
	}
	return fmt.Errorf("%s: %s", t.machine, strings.Join(lines, ", "))
}

func (t *tunnel) Read(p []byte) (int, error) {
	n, err := t.reader.Read(p)
	return n, t.reason(err)
}

func (t *tunnel) Write(p []byte) (int, error) {
	n, err := t.Conn.Write(p)
	return n, t.reason(err)
}

func (t *tunnel) Close() error {
	// A server can go on with a cancelled statement, and ssh would stay until its end.
	if t.ctx.Err() != nil {
		t.ssh.Kill()
	}
	return t.Conn.Close()
}

// PostgreSQL's driver dials through this, also to cancel a running statement.
func (c Connection) Dial(_, _ string) (net.Conn, error) {
	return dialMachine(context.Background(), c.Machine, c.Port)
}

func (c Connection) DialTimeout(network, address string, _ time.Duration) (net.Conn, error) {
	return c.Dial(network, address)
}

// MySQL's driver hides why a connection ended behind "bad connection". Its server speaks
// first, so a failure of ssh shows here, before the driver takes over.
func (c Connection) dialMySQL(ctx context.Context, _, _ string) (net.Conn, error) {
	t, err := dialMachine(ctx, c.Machine, c.Port)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { t.Close() })
	_, err = t.reader.Peek(1)
	if !stop() {
		return nil, ctx.Err()
	}
	if err != nil {
		err = t.reason(err)
		t.Close()
		return nil, err
	}
	return t, nil
}
