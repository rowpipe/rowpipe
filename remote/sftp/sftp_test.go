package sftp

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	pkgsftp "github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/rowpipe/rowpipe/remote"
	"github.com/rowpipe/rowpipe/remote/remotetest"
)

const (
	testUser     = "svc"
	testPassword = "hunter2"
)

func newSigner(t *testing.T) (ssh.Signer, []byte) {
	t.Helper()
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ssh.MarshalPrivateKey(private, "")
	if err != nil {
		t.Fatal(err)
	}
	return signer, pem.EncodeToMemory(block)
}

// server is an in-process SSH server whose SFTP subsystem serves the real
// filesystem, either by the pkg/sftp server or by an external sftp-server binary.
type server struct {
	binary  string
	host    string
	port    int
	hostKey ssh.Signer // ed25519
	ecdsa   ssh.Signer // a second host key
	userPEM []byte

	mu    sync.Mutex
	conns int // connections currently open
	open  []net.Conn
}

// drop cuts every connection made so far, as a network failure would.
func (s *server) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, conn := range s.open {
		conn.Close()
	}
	s.open = nil
}

func newServer(t *testing.T, binary ...string) *server {
	t.Helper()
	hostKey, _ := newSigner(t)
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ssh.NewSignerFromKey(ecKey)
	if err != nil {
		t.Fatal(err)
	}
	userSigner, userPEM := newSigner(t)

	config := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
			if c.User() == testUser && string(password) == testPassword {
				return nil, nil
			}
			return nil, errors.New("denied")
		},
		PublicKeyCallback: func(c ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if c.User() == testUser && string(key.Marshal()) == string(userSigner.PublicKey().Marshal()) {
				return nil, nil
			}
			return nil, errors.New("denied")
		},
	}
	config.AddHostKey(hostKey)
	config.AddHostKey(second)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	addr := listener.Addr().(*net.TCPAddr)
	s := &server{host: "127.0.0.1", port: addr.Port, hostKey: hostKey, ecdsa: second, userPEM: userPEM}
	s.binary = strings.Join(binary, "")
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go s.serve(conn, config)
		}
	}()
	return s
}

func (s *server) count(delta int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conns += delta
	return s.conns
}

func (s *server) serve(conn net.Conn, config *ssh.ServerConfig) {
	s.count(1)
	defer s.count(-1)
	s.mu.Lock()
	s.open = append(s.open, conn)
	s.mu.Unlock()
	defer conn.Close()
	sshConn, channels, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		return
	}
	defer sshConn.Close()
	go ssh.DiscardRequests(requests)
	for newChannel := range channels {
		channel, channelRequests, err := newChannel.Accept()
		if err != nil {
			return
		}
		go func() {
			for req := range channelRequests {
				req.Reply(req.Type == "subsystem" && string(req.Payload[4:]) == "sftp", nil)
			}
		}()
		if s.binary != "" {
			cmd := exec.Command(s.binary)
			cmd.Stdin, cmd.Stdout = channel, channel
			cmd.WaitDelay = time.Second
			_ = cmd.Run()
			channel.Close()
			return
		}
		sftpServer, err := pkgsftp.NewServer(channel)
		if err != nil {
			return
		}
		_ = sftpServer.Serve()
		sftpServer.Close()
		return
	}
}

// config is a working Config for root, pinned to the server's ed25519 key.
func (s *server) config(root string) Config {
	return Config{
		Host: s.host, Port: s.port, User: testUser, Password: testPassword,
		HostKeyFingerprint: ssh.FingerprintSHA256(s.hostKey.PublicKey()),
		HostKeyAlgorithms:  []string{ssh.KeyAlgoED25519},
		Root:               root,
	}
}

func newStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func writeFile(t *testing.T, root, key string, content io.Reader) {
	t.Helper()
	name := filepath.Join(root, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := io.Copy(f, content); err != nil {
		t.Fatal(err)
	}
}

// noTempFiles fails the test when an upload left a file behind.
func noTempFiles(t *testing.T, root string) {
	t.Helper()
	// A server may still be handling the removal as the client returns.
	var left []string
	for range 100 {
		left = left[:0]
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() && remote.IsTempKey(d.Name()) {
				left = append(left, p)
			}
			return nil
		})
		if len(left) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("temporary files left behind: %q", left)
}

func contract(srv *server) remotetest.NewReader {
	return func(t *testing.T, seeds []remotetest.Seed, _ remotetest.Options) remote.Reader {
		t.Helper()
		root := t.TempDir()
		t.Cleanup(func() { noTempFiles(t, root) })
		for _, seed := range seeds {
			writeFile(t, root, seed.Key, seed.Content())
		}
		return newStore(t, srv.config(root))
	}
}

func TestContract(t *testing.T) {
	remotetest.Run(t, contract(newServer(t)))
}

// TestContractOpenSSH runs the suite against OpenSSH's own sftp-server, which
// most servers a consumer meets are; skipped where it is not installed.
func TestContractOpenSSH(t *testing.T) {
	for _, binary := range []string{
		"/usr/lib/ssh/sftp-server", "/usr/lib/openssh/sftp-server",
		"/usr/libexec/openssh/sftp-server", "/usr/libexec/sftp-server",
	} {
		if _, err := os.Stat(binary); err == nil {
			remotetest.Run(t, contract(newServer(t, binary)))
			return
		}
	}
	t.Skip("no OpenSSH sftp-server on this machine")
}

// A lost connection must never pass for the end of a listing or of a file: a
// consumer would advance its cursor past files it never saw.
func TestLostConnectionIsAnError(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	for i := range 8 {
		writeFile(t, root, "d"+strconv.Itoa(i)+"/f.csv", strings.NewReader("x"))
	}
	const size = 8 << 20
	writeFile(t, root, "big", remotetest.Generated("big", size).Content())
	s := newStore(t, srv.config(root))

	// The failure races the library's own detection of it, hence the repeats.
	for range 20 {
		var got int
		var failure error
		for _, err := range s.List(t.Context(), "d", "") {
			if err != nil {
				failure = err
				break
			}
			got++
			srv.drop()
		}
		if failure == nil || errors.Is(failure, io.EOF) {
			t.Fatalf("listing cut after the first object yielded %d objects, error %v", got, failure)
		}

		for _, isPipelined := range []bool{false, true} {
			rc, _, err := s.Open(t.Context(), "big")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(rc, make([]byte, 1024)); err != nil {
				t.Fatal(err)
			}
			srv.drop()
			if isPipelined {
				_, err = io.Copy(io.Discard, rc) // WriteTo
			} else {
				_, err = io.ReadAll(struct{ io.Reader }{rc})
			}
			rc.Close()
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("pipelined=%v: a cut download ended with %v", isPipelined, err)
			}
		}
	}
}

// A file shortened under an open body is reported, not passed off as whole.
func TestShortFileIsAnError(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	s := newStore(t, srv.config(root))
	for _, isPipelined := range []bool{false, true} {
		writeFile(t, root, "f", strings.NewReader("0123456789"))
		rc, _, err := s.Open(t.Context(), "f")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(filepath.Join(root, "f"), 4); err != nil {
			t.Fatal(err)
		}
		if isPipelined {
			_, err = io.Copy(io.Discard, rc)
		} else {
			_, err = io.ReadAll(struct{ io.Reader }{rc})
		}
		rc.Close()
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("pipelined=%v: %v, want io.ErrUnexpectedEOF", isPipelined, err)
		}
	}
}

// TestContractWithoutPosixRename covers servers that only have SFTP's own rename,
// which does not overwrite.
func TestContractWithoutPosixRename(t *testing.T) {
	if err := pkgsftp.SetSFTPExtensions(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pkgsftp.SetSFTPExtensions("posix-rename@openssh.com", "hardlink@openssh.com", "statvfs@openssh.com"); err != nil {
			t.Fatal(err)
		}
	})
	remotetest.Run(t, contract(newServer(t)))
}

func open(t *testing.T, s *Store, key string) (string, error) {
	t.Helper()
	rc, _, err := s.Open(t.Context(), key)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	body, err := io.ReadAll(rc)
	return string(body), err
}

func TestHostKeyVerification(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	writeFile(t, root, "a", strings.NewReader("data"))
	other, _ := newSigner(t)
	addr := net.JoinHostPort(srv.host, strconv.Itoa(srv.port))
	knownHosts := func(keys ...ssh.PublicKey) string {
		var lines []string
		for _, key := range keys {
			lines = append(lines, knownhosts.Line([]string{knownhosts.Normalize(addr)}, key))
		}
		file := filepath.Join(t.TempDir(), "known_hosts")
		if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	cases := map[string]struct {
		mutate    func(*Config)
		isTrusted bool
	}{
		"pinned fingerprint": {func(*Config) {}, true},
		// The server also has an ECDSA key: ed25519 must be asked for unprompted.
		"pinned fingerprint, default algorithms": {func(c *Config) { c.HostKeyAlgorithms = nil }, true},
		"pin of the second key": {func(c *Config) {
			c.HostKeyFingerprint = ssh.FingerprintSHA256(srv.ecdsa.PublicKey())
			c.HostKeyAlgorithms = []string{ssh.KeyAlgoECDSA256}
		}, true},
		"wrong fingerprint": {func(c *Config) { c.HostKeyFingerprint = ssh.FingerprintSHA256(other.PublicKey()) }, false},
		// The file holds one of the server's two keys, not the one preferred by
		// default: the algorithm must be derived from the file.
		"known_hosts, ed25519 only": {func(c *Config) {
			c.HostKeyFingerprint, c.HostKeyAlgorithms = "", nil
			c.KnownHostsFile = knownHosts(srv.hostKey.PublicKey())
		}, true},
		"known_hosts, ecdsa only": {func(c *Config) {
			c.HostKeyFingerprint, c.HostKeyAlgorithms = "", nil
			c.KnownHostsFile = knownHosts(srv.ecdsa.PublicKey())
		}, true},
		"known_hosts, changed key": {func(c *Config) {
			c.HostKeyFingerprint, c.HostKeyAlgorithms = "", nil
			c.KnownHostsFile = knownHosts(other.PublicKey())
		}, false},
		"known_hosts, unknown host": {func(c *Config) {
			c.HostKeyFingerprint, c.HostKeyAlgorithms = "", nil
			c.KnownHostsFile = knownHosts()
		}, false},
	}
	for name, c := range cases {
		cfg := srv.config(root)
		c.mutate(&cfg)
		got, err := open(t, newStore(t, cfg), "a")
		switch {
		case c.isTrusted && (err != nil || got != "data"):
			t.Errorf("%s: Open = %q, %v", name, got, err)
		case !c.isTrusted && !errors.Is(err, ErrHostKey):
			t.Errorf("%s: error %v, want ErrHostKey", name, err)
		}
	}
}

func TestAuthentication(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	writeFile(t, root, "a", strings.NewReader("data"))

	cfg := srv.config(root)
	cfg.Password, cfg.PrivateKey = "", srv.userPEM
	if got, err := open(t, newStore(t, cfg), "a"); err != nil || got != "data" {
		t.Errorf("private key: %q, %v", got, err)
	}
	cfg = srv.config(root)
	cfg.Password = "wrong"
	if _, err := open(t, newStore(t, cfg), "a"); err == nil || errors.Is(err, remote.ErrNotFound) {
		t.Errorf("wrong password: %v", err)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	good := Config{Host: "h", User: "u", Password: "p", HostKeyFingerprint: "SHA256:" + strings.Repeat("A", 43)}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Config){
		"no host":            func(c *Config) { c.Host = "" },
		"no user":            func(c *Config) { c.User = "" },
		"no credential":      func(c *Config) { c.Password = "" },
		"bad key":            func(c *Config) { c.PrivateKey = []byte("nope") },
		"no host key":        func(c *Config) { c.HostKeyFingerprint = "" },
		"both host keys":     func(c *Config) { c.KnownHostsFile = "/dev/null" },
		"md5 fingerprint":    func(c *Config) { c.HostKeyFingerprint = "aa:bb:cc" },
		"short fingerprint":  func(c *Config) { c.HostKeyFingerprint = "SHA256:AAAA" },
		"missing known file": func(c *Config) { c.HostKeyFingerprint, c.KnownHostsFile = "", "/nonexistent" },
		"port":               func(c *Config) { c.Port = 70000 },
	} {
		cfg := good
		mutate(&cfg)
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
}

func listing(s *Store, prefix string) (keys []string, failure error) {
	for o, err := range s.List(context.Background(), prefix, "") {
		if err != nil {
			return keys, err
		}
		keys = append(keys, o.Key)
	}
	return keys, nil
}

func TestMissingRootIsNotAnEmptyOrAbsentStore(t *testing.T) {
	srv := newServer(t)
	s := newStore(t, srv.config(filepath.Join(t.TempDir(), "gone")))
	if _, err := listing(s, ""); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("List: %v, want fs.ErrNotExist", err)
	}
	for _, prefix := range []string{"", "sub/"} {
		var failure error
		for _, err := range s.ListDir(t.Context(), prefix, "") {
			failure = err
		}
		if !errors.Is(failure, fs.ErrNotExist) {
			t.Errorf("ListDir(%q): %v, want fs.ErrNotExist", prefix, failure)
		}
	}
	if _, err := open(t, s, "a"); err == nil || errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open: %v, want a failure other than ErrNotFound", err)
	}
	if err := s.Put(t.Context(), "a", strings.NewReader("x"), 1); err == nil {
		t.Error("Put created the root")
	}
	if err := s.Delete(t.Context(), "a"); err == nil {
		t.Error("Delete under a missing root succeeded")
	}
}

func TestSymlinksAndSpecialFiles(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	writeFile(t, root, "real/a.csv", strings.NewReader("a"))
	for link, target := range map[string]string{
		"file-link": "real/a.csv", "dir-link": "real", "dangling": "nope", "loop": "loop",
	} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.Mkfifo(filepath.Join(root, "pipe"), 0o600); err != nil {
		t.Fatal(err)
	}
	writeFile(t, root, ".remote-tmp-abandoned", strings.NewReader("half"))
	s := newStore(t, srv.config(root))

	got, err := listing(s, "")
	if err != nil || !slices.Equal(got, []string{"file-link", "real/a.csv"}) {
		t.Errorf("List = %q, %v", got, err)
	}
	for _, key := range []string{"pipe", "real", "dangling", ".remote-tmp-abandoned"} {
		if _, err := open(t, s, key); !errors.Is(err, remote.ErrNotFound) {
			t.Errorf("Open(%q): %v, want ErrNotFound", key, err)
		}
	}
	// Writes do not go through a symlinked directory.
	if err := s.Put(t.Context(), "dir-link/new.csv", strings.NewReader("x"), 1); err == nil {
		t.Error("Put through a symlinked directory succeeded")
	}
	if err := s.Delete(t.Context(), "dir-link/a.csv"); err == nil {
		t.Error("Delete through a symlinked directory succeeded")
	}
	// Deleting a link removes the link, not the file it points to.
	if err := s.Delete(t.Context(), "file-link"); err != nil {
		t.Fatal(err)
	}
	if got, err := listing(s, ""); err != nil || !slices.Equal(got, []string{"real/a.csv"}) {
		t.Errorf("after deleting the link: List = %q, %v", got, err)
	}
}

// An unreadable sub-directory is left out, as in a glob scan.
func TestListSkipsForbiddenDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	srv := newServer(t)
	root := t.TempDir()
	writeFile(t, root, "open.csv", strings.NewReader("o"))
	writeFile(t, root, "shut/x.csv", strings.NewReader("x"))
	shut := filepath.Join(root, "shut")
	if err := os.Chmod(shut, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(shut, 0o755) })
	got, err := listing(newStore(t, srv.config(root)), "")
	if err != nil || !slices.Equal(got, []string{"open.csv"}) {
		t.Errorf("List = %q, %v", got, err)
	}
}

func TestConnectionsAreReleasedAndCancelFailsReads(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	writeFile(t, root, "big", remotetest.Generated("big", 4<<20).Content())
	s := newStore(t, srv.config(root))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rc, _, err := s.Open(ctx, "big")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(rc, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	cancel()
	// The hook runs on its own goroutine.
	time.Sleep(100 * time.Millisecond)
	if _, err := io.ReadAll(rc); !errors.Is(err, context.Canceled) {
		t.Errorf("read after cancel: %v, want context.Canceled", err)
	}
	rc.Close()
	rc.Close() // a second Close is harmless

	for range s.List(t.Context(), "", "") {
		break
	}
	_, _ = open(t, s, "missing")
	for range 100 {
		if srv.count(0) == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("%d connections left open", srv.count(0))
}

// A server that accepts and then says nothing must not hang a call.
func TestSilentServer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg := Config{Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port, User: "u", Password: "p",
		HostKeyFingerprint: "SHA256:" + strings.Repeat("A", 43), DialTimeout: 200 * time.Millisecond}
	if _, err := open(t, newStore(t, cfg), "a"); err == nil {
		t.Error("Open succeeded against a silent server")
	}

	cfg.DialTimeout = time.Minute
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err = newStore(t, cfg).Open(ctx, "a")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 10*time.Second {
		t.Errorf("Open: %v after %v, want context.DeadlineExceeded promptly", err, time.Since(start))
	}
}

func TestRename(t *testing.T) {
	srv := newServer(t)
	root := t.TempDir()
	s := newStore(t, srv.config(root))
	ctx := context.Background()
	writeFile(t, root, "in.csv", strings.NewReader("new"))
	writeFile(t, root, "archive/in.csv", strings.NewReader("old"))

	if err := s.Rename(ctx, "in.csv", "archive/in.csv"); err != nil {
		t.Fatal(err)
	}
	if got, err := open(t, s, "archive/in.csv"); err != nil || got != "new" {
		t.Fatalf("target = %q, %v; want the moved content", got, err)
	}
	if _, err := open(t, s, "in.csv"); !errors.Is(err, remote.ErrNotFound) {
		t.Fatalf("source still there: %v", err)
	}
	if err := s.Rename(ctx, "in.csv", "archive/again.csv"); !errors.Is(err, remote.ErrNotFound) {
		t.Fatalf("missing source = %v, want ErrNotFound", err)
	}
	if err := s.Rename(ctx, "archive/in.csv", "a/b/c.csv"); err != nil {
		t.Fatalf("new parent directories: %v", err)
	}
	if err := s.Rename(ctx, "a/b/c.csv", "../escape.csv"); err == nil {
		t.Fatal("a key leaving Root must be refused")
	}
	noTempFiles(t, root)
}
