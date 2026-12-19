// Package sftp is the SFTP backend of the remote package, over
// github.com/pkg/sftp and golang.org/x/crypto/ssh.
//
// Every call dials its own connection and closes it when the call ends (for Open,
// when the body is closed). Nothing is retried and there is no pool. The server's
// host key is always verified: Config takes a known_hosts file or a pinned
// fingerprint, and there is no option to skip the check.
//
// The package never reads the environment, an SSH agent or ~/.ssh: credentials and
// host keys are Config fields.
package sftp

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"net"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	pkgsftp "github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/rowpipe/rowpipe/remote"
)

const (
	defaultPort        = 22
	defaultDialTimeout = 30 * time.Second
	// cleanupGrace is how long a cancelled Put may still use the connection to
	// remove its temporary file, and how long closing a body may take.
	cleanupGrace = 5 * time.Second
	// writeConcurrency is the number of 32 KiB write requests in flight in a Put.
	writeConcurrency = 16
)

// ErrHostKey is returned (wrapped) when the server's host key is not the one the
// Config trusts. It is a configuration problem or an attack, not a transient
// failure.
var ErrHostKey = errors.New("sftp: host key not trusted")

// Config describes one directory of one SFTP server.
type Config struct {
	// Host is required.
	Host string
	// Port defaults to 22.
	Port int
	// User is required.
	User string

	// Password and PrivateKey (PEM, decrypted with Passphrase when encrypted) are
	// the credentials; give at least one. With both, the key is tried first.
	Password   string
	PrivateKey []byte
	Passphrase string

	// Exactly one of KnownHostsFile and HostKeyFingerprint is required.
	//
	// KnownHostsFile is the path of an OpenSSH known_hosts file holding the server.
	KnownHostsFile string
	// HostKeyFingerprint pins the server's host key, as "SHA256:..." printed by
	// ssh-keygen -lf.
	HostKeyFingerprint string
	// HostKeyAlgorithms restricts which host key the server presents. Empty derives
	// it from KnownHostsFile; with a fingerprint it prefers ed25519, as OpenSSH
	// does, so set it to pin another key type of a server that has an ed25519 key.
	HostKeyAlgorithms []string

	// Root is the directory keys are relative to: absolute, or relative to the
	// login directory, which is also what empty means. It must exist.
	Root string

	// DialTimeout bounds connecting and the handshake. Default 30s. Transfers are
	// bounded only by the caller's context.
	DialTimeout time.Duration
}

// Store is a remote.Reader and remote.Writer over one directory of an SFTP server.
type Store struct {
	addr        string
	root        string
	dialTimeout time.Duration
	ssh         ssh.ClientConfig
}

var (
	_ remote.Reader    = (*Store)(nil)
	_ remote.DirLister = (*Store)(nil)
	_ remote.Writer    = (*Store)(nil)
)

// New builds a Store. It reads the known_hosts file and parses the key, and makes
// no connection.
func New(cfg Config) (*Store, error) {
	if cfg.Host == "" || cfg.User == "" {
		return nil, errors.New("sftp: Host and User are required")
	}
	if cfg.Port < 0 || cfg.Port > 65535 {
		return nil, fmt.Errorf("sftp: Port %d is outside 1..65535", cfg.Port)
	}
	if cfg.DialTimeout < 0 {
		return nil, errors.New("sftp: DialTimeout is negative")
	}
	port := cfg.Port
	if port == 0 {
		port = defaultPort
	}
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(port))
	auth, err := authMethods(cfg)
	if err != nil {
		return nil, err
	}
	check, algorithms, err := hostKeyPolicy(cfg, addr)
	if err != nil {
		return nil, err
	}
	root := "."
	if cfg.Root != "" {
		root = path.Clean(cfg.Root)
	}
	timeout := cfg.DialTimeout
	if timeout == 0 {
		timeout = defaultDialTimeout
	}
	return &Store{
		addr:        addr,
		root:        root,
		dialTimeout: timeout,
		ssh: ssh.ClientConfig{
			User:              cfg.User,
			Auth:              auth,
			HostKeyCallback:   check,
			HostKeyAlgorithms: algorithms,
		},
	}, nil
}

func authMethods(cfg Config) ([]ssh.AuthMethod, error) {
	var auth []ssh.AuthMethod
	if len(cfg.PrivateKey) > 0 {
		var signer ssh.Signer
		var err error
		if cfg.Passphrase != "" {
			signer, err = ssh.ParsePrivateKeyWithPassphrase(cfg.PrivateKey, []byte(cfg.Passphrase))
		} else {
			signer, err = ssh.ParsePrivateKey(cfg.PrivateKey)
		}
		if err != nil {
			return nil, fmt.Errorf("sftp: PrivateKey: %w", err)
		}
		auth = append(auth, ssh.PublicKeys(signer))
	}
	if cfg.Password != "" {
		password := cfg.Password
		// Many servers ask for a password through keyboard-interactive instead.
		answer := func(_, _ string, questions []string, echos []bool) ([]string, error) {
			answers := make([]string, len(questions))
			for i := range questions {
				if !echos[i] {
					answers[i] = password
				}
			}
			return answers, nil
		}
		auth = append(auth, ssh.Password(password), ssh.KeyboardInteractive(answer))
	}
	if len(auth) == 0 {
		return nil, errors.New("sftp: a Password or a PrivateKey is required")
	}
	return auth, nil
}

func hostKeyPolicy(cfg Config, addr string) (ssh.HostKeyCallback, []string, error) {
	switch {
	case (cfg.KnownHostsFile == "") == (cfg.HostKeyFingerprint == ""):
		return nil, nil, errors.New("sftp: exactly one of KnownHostsFile and HostKeyFingerprint is required")
	case cfg.HostKeyFingerprint != "":
		want := cfg.HostKeyFingerprint
		digest, isSHA256 := strings.CutPrefix(want, "SHA256:")
		if raw, err := base64.RawStdEncoding.DecodeString(digest); !isSHA256 || err != nil || len(raw) != 32 {
			return nil, nil, fmt.Errorf("sftp: HostKeyFingerprint %q is not a SHA256:... fingerprint", want)
		}
		check := func(_ string, _ net.Addr, key ssh.PublicKey) error {
			if got := ssh.FingerprintSHA256(key); got != want {
				return fmt.Errorf("%w: server presented %s %s", ErrHostKey, key.Type(), got)
			}
			return nil
		}
		algorithms := cfg.HostKeyAlgorithms
		if len(algorithms) == 0 {
			// The library would ask for ECDSA ahead of ed25519, and so miss a pin of
			// the key OpenSSH shows.
			algorithms = []string{
				ssh.KeyAlgoED25519,
				ssh.KeyAlgoECDSA256, ssh.KeyAlgoECDSA384, ssh.KeyAlgoECDSA521,
				ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256,
			}
		}
		return check, algorithms, nil
	}
	known, err := knownhosts.New(cfg.KnownHostsFile)
	if err != nil {
		return nil, nil, fmt.Errorf("sftp: KnownHostsFile: %w", err)
	}
	check := func(hostname string, remoteAddr net.Addr, key ssh.PublicKey) error {
		if err := known(hostname, remoteAddr, key); err != nil {
			return fmt.Errorf("%w: %w", ErrHostKey, err)
		}
		return nil
	}
	algorithms := cfg.HostKeyAlgorithms
	if len(algorithms) == 0 {
		algorithms = knownAlgorithms(known, addr)
	}
	return check, algorithms, nil
}

// knownAlgorithms asks for the key types the file records for addr, so the server
// is asked for a key that can be compared: otherwise a server with several keys may
// present one the file lacks. It learns them from the error for a key that matches
// nothing. A host the file does not hold yields none, and fails at the handshake.
func knownAlgorithms(known ssh.HostKeyCallback, addr string) []string {
	var keyErr *knownhosts.KeyError
	if !errors.As(known(addr, &net.TCPAddr{IP: net.IPv4zero}, noKey{}), &keyErr) {
		return nil
	}
	var algorithms []string
	for _, k := range keyErr.Want {
		names := []string{k.Key.Type()}
		if k.Key.Type() == ssh.KeyAlgoRSA {
			names = []string{ssh.KeyAlgoRSASHA512, ssh.KeyAlgoRSASHA256}
		}
		for _, name := range names {
			if !slices.Contains(algorithms, name) {
				algorithms = append(algorithms, name)
			}
		}
	}
	return algorithms
}

// noKey is a public key that equals none.
type noKey struct{}

func (noKey) Type() string                        { return "none" }
func (noKey) Marshal() []byte                     { return nil }
func (noKey) Verify([]byte, *ssh.Signature) error { return errors.New("sftp: not a key") }

// session is one connection, used by one call.
type session struct {
	conn   net.Conn
	ssh    *ssh.Client
	client *pkgsftp.Client
	stop   func() bool // unregisters the context hook
}

// dial connects. Once ctx is cancelled the connection keeps working for grace and
// then fails every operation.
func (s *Store) dial(ctx context.Context, grace time.Duration) (*session, error) {
	dialer := net.Dialer{Timeout: s.dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return nil, fmt.Errorf("sftp: connect %s: %w", s.addr, err)
	}
	// The handshake has no context parameter; a deadline bounds it.
	_ = conn.SetDeadline(time.Now().Add(s.dialTimeout))
	abort := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	fail := func(err error) (*session, error) {
		abort()
		conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return nil, fmt.Errorf("sftp: connect %s: %w", s.addr, err)
	}
	config := s.ssh
	sshConn, channels, requests, err := ssh.NewClientConn(conn, s.addr, &config)
	if err != nil {
		return fail(err)
	}
	sshClient := ssh.NewClient(sshConn, channels, requests)
	client, err := pkgsftp.NewClient(sshClient)
	if err != nil {
		return fail(err)
	}
	if !abort() { // cancelled during the handshake
		return fail(context.Canceled)
	}
	_ = conn.SetDeadline(time.Time{})
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now().Add(grace)) })
	return &session{conn: conn, ssh: sshClient, client: client, stop: stop}, nil
}

func (c *session) close() {
	c.stop()
	// Closing the connection first means a stalled server cannot hang the rest.
	c.ssh.Close()
	c.client.Close()
}

// path is the server path of a key or fs path ("." is the root).
func (s *Store) path(name string) string {
	return path.Join(s.root, name)
}

// tree is the root directory as an fs.FS, for remote.ListFS.
type tree struct {
	s      *Store
	client *pkgsftp.Client
}

var (
	_ fs.ReadDirFS  = tree{}
	_ fs.ReadLinkFS = tree{}
	_ fs.StatFS     = tree{}
)

func (t tree) Open(name string) (fs.File, error) {
	f, err := t.client.Open(t.s.path(name))
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	return f, nil
}

func (t tree) ReadDir(name string) ([]fs.DirEntry, error) {
	full := t.s.path(name)
	infos, err := t.client.ReadDir(full)
	if err == nil {
		// The library reads a request it could not send (io.EOF from the closed
		// channel) as the end of the directory. A further request shows whether the
		// connection outlived the listing; without it a partial one could pass for
		// whole, and a cursor consumer would skip files for good.
		if _, aliveErr := t.client.Lstat(full); aliveErr != nil {
			err = notEOF(aliveErr)
		}
	}
	if err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: err}
	}
	entries := make([]fs.DirEntry, 0, len(infos))
	for _, info := range infos {
		// A name with a slash in it would forge a key; no sane server sends one.
		if n := info.Name(); n == "" || n == "." || n == ".." || strings.Contains(n, "/") {
			continue
		}
		entries = append(entries, fs.FileInfoToDirEntry(info))
	}
	return entries, nil
}

// Stat follows symlinks. A server's generic refusal (a link loop, a link through a
// file) is reported as absent: it concerns this one entry, unlike a lost
// connection, which is not a *StatusError.
func (t tree) Stat(name string) (fs.FileInfo, error) {
	info, err := t.client.Stat(t.s.path(name))
	if err != nil {
		var status *pkgsftp.StatusError
		if name != "." && errors.As(err, &status) {
			err = fmt.Errorf("%w (%v)", fs.ErrNotExist, err)
		}
		return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	return info, nil
}

func (t tree) Lstat(name string) (fs.FileInfo, error) {
	info, err := t.client.Lstat(t.s.path(name))
	if err != nil {
		return nil, &fs.PathError{Op: "lstat", Path: name, Err: err}
	}
	return info, nil
}

func (t tree) ReadLink(name string) (string, error) {
	target, err := t.client.ReadLink(t.s.path(name))
	if err != nil {
		return "", &fs.PathError{Op: "readlink", Path: name, Err: err}
	}
	return target, nil
}

// List implements remote.Reader over the files below Root, reading one directory at
// a time and ordering keys as remote.ListFS does. The server resolves symlinks, so
// a link can reach a file outside Root; symlinked directories are not entered.
func (s *Store) List(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, remote.ListFS)
}

// ListDir implements remote.DirLister, reading only the directory prefix names.
func (s *Store) ListDir(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, remote.ListDirFS)
}

type listFunc func(ctx context.Context, fsys fs.FS, prefix, startAfter string) iter.Seq2[remote.Object, error]

func (s *Store) list(ctx context.Context, prefix, startAfter string, walk listFunc) iter.Seq2[remote.Object, error] {
	return func(yield func(remote.Object, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(remote.Object{}, err)
			return
		}
		c, err := s.dial(ctx, 0)
		if err != nil {
			yield(remote.Object{}, err)
			return
		}
		defer c.close()
		for obj, err := range walk(ctx, tree{s, c.client}, prefix, startAfter) {
			if !yield(obj, notEOF(err)) {
				return
			}
		}
	}
}

// Open implements remote.Reader. The connection lives until the body is closed;
// cancelling ctx fails further reads.
func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, remote.Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, remote.Object{}, err
	}
	if err := remote.ValidateKey(key); err != nil {
		return nil, remote.Object{}, err
	}
	if !fs.ValidPath(key) || remote.IsTempKey(key) {
		return nil, remote.Object{}, fmt.Errorf("%w: %q", remote.ErrNotFound, key)
	}
	c, err := s.dial(ctx, 0)
	if err != nil {
		return nil, remote.Object{}, err
	}
	f, info, err := s.openFile(c.client, key)
	if err != nil {
		c.close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return nil, remote.Object{}, fmt.Errorf("sftp: open %q: %w", key, notEOF(err))
	}
	return &body{ctx: ctx, session: c, file: f, size: info.Size()}, remote.FileObject(key, info), nil
}

func (s *Store) openFile(client *pkgsftp.Client, key string) (*pkgsftp.File, fs.FileInfo, error) {
	full := s.path(key)
	// Stat before open: opening a FIFO would block, and a directory is not an object.
	info, err := client.Stat(full)
	if err != nil {
		return nil, nil, s.openError(client, key, err)
	}
	if !info.Mode().IsRegular() {
		return nil, nil, remote.ErrNotFound
	}
	f, err := client.Open(full)
	if err != nil {
		return nil, nil, s.openError(client, key, err)
	}
	info, err = f.Stat()
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, nil, remote.ErrNotFound
	}
	return f, info, nil
}

// openError maps a failure to reach key. A missing root is not ErrNotFound: that
// would tell a consumer every object was deleted.
func (s *Store) openError(client *pkgsftp.Client, key string, err error) error {
	var status *pkgsftp.StatusError
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if _, rootErr := client.Stat(s.root); rootErr != nil {
			return fmt.Errorf("root %q: %w", s.root, rootErr)
		}
		return remote.ErrNotFound
	case errors.As(err, &status) && s.isBelowFile(client, key):
		// Some servers answer a path through a file with a generic failure.
		return remote.ErrNotFound
	}
	return err
}

// isBelowFile reports whether a parent component of key is not a directory.
func (s *Store) isBelowFile(client *pkgsftp.Client, key string) bool {
	for i := range len(key) {
		if key[i] != '/' {
			continue
		}
		info, err := client.Stat(s.path(key[:i]))
		if err != nil {
			return false
		}
		if !info.IsDir() {
			return true
		}
	}
	return false
}

// body streams an open remote file and owns its connection.
type body struct {
	ctx     context.Context
	session *session
	file    *pkgsftp.File
	size    int64 // as described by Open
	read    int64
	closed  bool
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.file.Read(p)
	b.read += int64(n)
	if err == io.EOF && b.read >= b.size {
		return n, io.EOF
	}
	return n, b.wrap(err)
}

// WriteTo lets io.Copy use the library's pipelined reads, which matter on a link
// with latency.
func (b *body) WriteTo(w io.Writer) (int64, error) {
	n, err := b.file.WriteTo(w)
	b.read += n
	if err == nil && b.read < b.size {
		err = io.EOF // the library's nil means it saw the end, too early here
	}
	return n, b.wrap(err)
}

// wrap reports a failed read. An end of file short of the size is one: the library
// also yields io.EOF when a request cannot be sent over a dying connection.
func (b *body) wrap(err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := b.ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w (%v)", ctxErr, err)
	}
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("sftp: read ended after %d of %d bytes: %w", b.read, b.size, notEOF(err))
	}
	return err
}

// notEOF replaces an error carrying io.EOF, so that no caller takes a lost
// connection for the end of a stream. It passes nil and every other error through.
func notEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("%w (%v)", io.ErrUnexpectedEOF, err)
	}
	return err
}

// Close closes the file and the connection. It does not read what is left.
func (b *body) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	_ = b.session.conn.SetDeadline(time.Now().Add(cleanupGrace))
	err := b.file.Close()
	b.session.close()
	return b.wrap(err)
}

// Put implements remote.Writer: it uploads to a temporary file beside the target
// and renames it into place, creating missing parent directories (never Root).
//
// With the posix-rename@openssh.com extension (OpenSSH has it) replacing an object
// is atomic. Without it, the old file is set aside, the new one renamed in and the
// old one removed, so the key is briefly absent, though never partly written. A
// connection lost during an upload can leave a temporary file, which no method of
// this package reports.
func (s *Store) Put(ctx context.Context, key string, content io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	if !fs.ValidPath(key) || remote.IsTempKey(key) {
		return fmt.Errorf("sftp: put: %q cannot name a file", key)
	}
	if size < 0 {
		return fmt.Errorf("sftp: put %q: negative size %d", key, size)
	}
	c, err := s.dial(ctx, cleanupGrace)
	if err != nil {
		return err
	}
	defer c.close()
	upload := remote.NewPutBody(ctx, content, size)
	if err := s.put(ctx, c.client, key, upload); err != nil {
		if cause := upload.Failure(); cause != nil {
			err = cause
		} else if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return fmt.Errorf("sftp: put %q: %w", key, notEOF(err))
	}
	return nil
}

func (s *Store) put(ctx context.Context, client *pkgsftp.Client, key string, upload *remote.PutBody) error {
	if info, err := client.Stat(s.root); err != nil {
		return fmt.Errorf("root %q: %w", s.root, err)
	} else if !info.IsDir() {
		return fmt.Errorf("root %q is not a directory", s.root)
	}
	dir := path.Dir(key)
	if err := s.makePlainDirs(client, dir); err != nil {
		return err
	}
	tmp := s.path(path.Join(dir, remote.TempName()))
	f, err := client.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL)
	if err != nil {
		return err
	}
	isCommitted := false
	defer func() {
		if !isCommitted {
			f.Close() // a no-op error when already closed
			_ = client.Remove(tmp)
		}
	}()

	if _, err := f.ReadFromWithConcurrency(upload, writeConcurrency); err != nil {
		return err
	}
	if err := upload.Err(); err != nil {
		return err
	}
	if _, isSupported := client.HasExtension("fsync@openssh.com"); isSupported {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rename(client, tmp, s.path(key)); err != nil {
		return err
	}
	isCommitted = true
	return nil
}

// rename moves tmp onto target, replacing an existing file.
func rename(client *pkgsftp.Client, tmp, target string) error {
	if _, isSupported := client.HasExtension("posix-rename@openssh.com"); isSupported {
		return client.PosixRename(tmp, target)
	}
	// SFTP's own rename does not overwrite.
	err := client.Rename(tmp, target)
	if err == nil {
		return nil
	}
	if info, statErr := client.Lstat(target); statErr != nil || info.IsDir() {
		return err
	}
	aside := path.Join(path.Dir(target), remote.TempName())
	if err := client.Rename(target, aside); err != nil {
		return err
	}
	if err := client.Rename(tmp, target); err != nil {
		if restoreErr := client.Rename(aside, target); restoreErr != nil {
			return fmt.Errorf("%w; the previous content is left at %q: %w", err, aside, restoreErr)
		}
		return err
	}
	_ = client.Remove(aside)
	return nil
}

// makePlainDirs creates the directory dir ("." is the root) and its parents,
// refusing to pass through anything that is not a real directory.
func (s *Store) makePlainDirs(client *pkgsftp.Client, dir string) error {
	if dir == "." {
		return nil
	}
	current := ""
	for seg := range strings.SplitSeq(dir, "/") {
		current = path.Join(current, seg)
		full := s.path(current)
		info, err := client.Lstat(full)
		if errors.Is(err, fs.ErrNotExist) {
			mkdirErr := client.Mkdir(full)
			// Another writer may have made it first; what is there now decides.
			if info, err = client.Lstat(full); err != nil && mkdirErr != nil {
				err = mkdirErr
			}
		}
		if err != nil {
			return fmt.Errorf("directory %q: %w", current, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("%q is not a directory", current)
		}
	}
	return nil
}

// Rename moves the object at oldKey to newKey on the server, creating missing
// parent directories of newKey (never Root) and replacing any file there, with the
// guarantees Put's final step has. No content travels, so a file written under
// oldKey just before the call is moved, never lost. It is not part of
// remote.Writer: only a backend with a real directory tree can do it. An oldKey
// that names no file is ErrNotFound.
func (s *Store) Rename(ctx context.Context, oldKey, newKey string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, key := range []string{oldKey, newKey} {
		if err := remote.ValidateObjectKey(key); err != nil {
			return err
		}
		if !fs.ValidPath(key) || remote.IsTempKey(key) {
			return fmt.Errorf("sftp: rename: %q cannot name a file", key)
		}
	}
	c, err := s.dial(ctx, cleanupGrace)
	if err != nil {
		return err
	}
	defer c.close()
	if err := s.move(c.client, oldKey, newKey); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return fmt.Errorf("sftp: rename %q to %q: %w", oldKey, newKey, notEOF(err))
	}
	return nil
}

func (s *Store) move(client *pkgsftp.Client, oldKey, newKey string) error {
	info, err := client.Stat(s.path(oldKey))
	if err != nil {
		return s.openError(client, oldKey, err)
	}
	if !info.Mode().IsRegular() {
		return remote.ErrNotFound
	}
	if oldKey == newKey {
		return nil
	}
	if err := s.makePlainDirs(client, path.Dir(newKey)); err != nil {
		return err
	}
	return rename(client, s.path(oldKey), s.path(newKey))
}

// Delete implements remote.Writer. Only an object is removed: a key that names
// nothing, a directory or a special file is left alone without error. Emptied
// directories stay.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	if !fs.ValidPath(key) || remote.IsTempKey(key) {
		return nil
	}
	c, err := s.dial(ctx, 0)
	if err != nil {
		return err
	}
	defer c.close()
	if err := s.delete(c.client, key); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return fmt.Errorf("sftp: delete %q: %w", key, notEOF(err))
	}
	return nil
}

func (s *Store) delete(client *pkgsftp.Client, key string) error {
	// A missing root is a failure, not an absent object.
	if _, err := client.Stat(s.root); err != nil {
		return fmt.Errorf("root %q: %w", s.root, err)
	}
	for i := range len(key) {
		if key[i] != '/' {
			continue
		}
		info, err := client.Lstat(s.path(key[:i]))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil
		case err != nil:
			return err
		case info.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("%q is a symlink, not a directory", key[:i])
		case !info.IsDir():
			return nil
		}
	}
	full := s.path(key)
	info, err := client.Lstat(full)
	if err == nil && info.Mode()&fs.ModeSymlink != 0 {
		info, err = client.Stat(full) // the link is an object when its target is a file
	}
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return err
	case !info.Mode().IsRegular():
		return nil
	}
	if err := client.Remove(full); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
