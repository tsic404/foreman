package release

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Fetcher reads one artifact's bytes. The production implementation refuses
// any scheme but http(s), a URL with userinfo, and a body over the bound.
type Fetcher interface {
	Fetch(ctx context.Context, rawURL string, limit int64) ([]byte, error)
}

// HTTPFetcher is the controlled-source fetcher.
type HTTPFetcher struct {
	Client   *http.Client
	MaxBytes int64
}

// NewHTTPFetcher returns a fetcher with redirects capped and no userinfo
// accepted.
func NewHTTPFetcher() *HTTPFetcher {
	return &HTTPFetcher{
		Client: &http.Client{
			Timeout: 2 * time.Minute,
			CheckRedirect: func(request *http.Request, via []*http.Request) error {
				if len(via) >= 3 {
					return errors.New("artifact source redirects too many times")
				}
				if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
					return errors.New("artifact source redirected to a non-http(s) URL")
				}
				if request.URL.User != nil {
					return errors.New("artifact source redirected to a URL with credentials")
				}
				return nil
			},
		},
		MaxBytes: MaxArtifactBytes,
	}
}

// Fetch downloads one artifact into memory.
func (f *HTTPFetcher) Fetch(ctx context.Context, rawURL string, limit int64) ([]byte, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed.Host == "" {
		return nil, errors.New("artifact url is not absolute")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, errors.New("artifact url must be http(s)")
	}
	if parsed.User != nil {
		return nil, errors.New("artifact url must not carry credentials")
	}
	client := f.Client
	if client == nil {
		client = http.DefaultClient
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("artifact source answered HTTP %d", response.StatusCode)
	}
	if limit <= 0 {
		limit = f.MaxBytes
	}
	if limit <= 0 {
		limit = MaxArtifactBytes
	}
	return readBounded(response.Body, response.ContentLength, limit)
}

// readBounded reads at most limit bytes. A declared length inside the bound is
// allocated once and filled: io.ReadAll grows its buffer by doubling, so a
// 275 MiB artifact ends up holding a 512 MiB buffer plus the copy during
// growth. Verification runs in the control plane, whose memory limit has to
// cover one such download, and that transient is what a real Agent CLI hits.
func readBounded(r io.Reader, length, limit int64) ([]byte, error) {
	if length > limit {
		return nil, fmt.Errorf("artifact exceeds the %d byte verification bound", limit)
	}
	if length > 0 {
		body := make([]byte, length)
		if _, err := io.ReadFull(r, body); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, errors.New("artifact ended before its declared length")
			}
			return nil, err
		}
		var extra [1]byte
		n, err := r.Read(extra[:])
		if n > 0 {
			return nil, fmt.Errorf("artifact exceeds the %d byte verification bound", limit)
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		return body, nil
	}
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("artifact exceeds the %d byte verification bound", limit)
	}
	return body, nil
}

// Verifier checks one artifact's digest, size, executable platform and the
// runtime it links.
type Verifier struct {
	Fetcher  Fetcher
	MaxBytes int64
	// Cache retains bytes only after every verification check passed.
	Cache ArtifactCache
	// Libcs is what the deployment's client platform provides, in preference
	// order (for example ["glibc","musl"]). An artifact that links a family
	// outside this set is refused: publishing it would hand a Job a binary its
	// carrier cannot start (V2-C20). Empty means the caller declared no client
	// platform; the declared-vs-actual libc check still applies.
	Libcs []string
}

// Verify reads and judges one platform entry. A missing fetcher fails closed:
// an unverified artifact is never reported as verified.
func (v Verifier) Verify(ctx context.Context, domain string, artifact Artifact) Verification {
	verification, _ := v.VerifyBytes(ctx, domain, artifact)
	return verification
}

// VerifyBytes is Verify plus the verified payload, which is also the value
// retained in the cache. A cache write failure fails the verification: a
// release pointer must not name bytes no consumer can retrieve.
func (v Verifier) VerifyBytes(ctx context.Context, domain string, artifact Artifact) (Verification, []byte) {
	verification := Verification{Platform: artifact.Platform, VerifiedAt: time.Now().UTC()}
	if v.Fetcher == nil {
		verification.Reason = "no artifact fetcher is wired"
		return verification, nil
	}
	limit := v.MaxBytes
	if limit <= 0 {
		limit = MaxArtifactBytes
	}
	body, err := v.Fetcher.Fetch(ctx, artifact.URL, limit)
	if err != nil {
		verification.Reason = "download failed: " + err.Error()
		return verification, nil
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	verification.Digest = digest
	verification.Size = int64(len(body))
	if !strings.EqualFold(digest, artifact.Digest) {
		verification.Reason = "sha256 does not match the registered digest"
		return verification, nil
	}
	if artifact.Size > 0 && int64(len(body)) != artifact.Size {
		verification.Reason = fmt.Sprintf("size is %d bytes, registered %d", len(body), artifact.Size)
		return verification, nil
	}
	machine, err := executableMachine(body, artifact.Platform)
	if err != nil {
		verification.Reason = err.Error()
		return verification, nil
	}
	verification.Machine = machine
	// The client platform's runtime families are a Linux concept: the carrier
	// is the Linux Job image, so only a Linux payload is judged against it. A
	// declared libc on another OS has nothing to check against and is left to
	// the platform inspector above.
	if strings.EqualFold(artifact.Platform.OS, "linux") {
		libc, interpreter, err := elfInterpreter(body)
		if err != nil {
			verification.Reason = err.Error()
			return verification, nil
		}
		verification.Libc = libc
		if want := strings.ToLower(strings.TrimSpace(artifact.Platform.Libc)); want != "" && want != libc {
			verification.Reason = fmt.Sprintf("artifact links %s, but the platform declares %q", describeLibc(libc, interpreter), want)
			return verification, nil
		}
		if libc != "" && !v.provides(libc) {
			verification.Reason = fmt.Sprintf("artifact links %s (%s), which this deployment's client platform does not provide", libc, interpreter)
			return verification, nil
		}
	}
	if v.Cache != nil {
		if err := v.Cache.Put(ctx, domain, digest, body); err != nil {
			verification.Reason = "verified artifact could not be cached: " + err.Error()
			return verification, nil
		}
	}
	verification.OK = true
	return verification, body
}

// provides reports whether the configured client platform carries one runtime
// family. An unconfigured set declares nothing and skips the check.
func (v Verifier) provides(libc string) bool {
	if len(v.Libcs) == 0 {
		return true
	}
	for _, provided := range v.Libcs {
		if strings.EqualFold(strings.TrimSpace(provided), libc) {
			return true
		}
	}
	return false
}

// describeLibc names the runtime an artifact links for an operator-facing
// reason string.
func describeLibc(libc, interpreter string) string {
	if libc == "" {
		return "no runtime (static)"
	}
	return libc + " (" + interpreter + ")"
}

// elfInterpreter reads the program interpreter of a Linux ELF and classifies
// the runtime family it links. A static payload has none, which is a complete
// answer: it needs nothing from the client platform.
func elfInterpreter(body []byte) (libc, interpreter string, err error) {
	if len(body) < 58 || body[0] != 0x7f || body[1] != 'E' || body[2] != 'L' || body[3] != 'F' {
		return "", "", errors.New("artifact is not an ELF executable")
	}
	var order binary.ByteOrder
	switch body[5] {
	case 1:
		order = binary.LittleEndian
	case 2:
		order = binary.BigEndian
	default:
		return "", "", errors.New("ELF data encoding is not readable")
	}
	if body[4] != 2 {
		return "", "", errors.New("artifact is not a 64-bit ELF executable")
	}
	phoff := order.Uint64(body[32:40])
	phentsize := uint64(order.Uint16(body[54:56]))
	phnum := uint64(order.Uint16(body[56:58]))
	if phnum == 0 {
		return "", "", nil
	}
	if phentsize < 56 || phoff+phnum*phentsize > uint64(len(body)) {
		return "", "", errors.New("ELF program headers are truncated")
	}
	for i := uint64(0); i < phnum; i++ {
		header := body[phoff+i*phentsize:]
		if order.Uint32(header[0:4]) != 3 { // PT_INTERP
			continue
		}
		offset := order.Uint64(header[8:16])
		size := order.Uint64(header[32:40])
		if size == 0 || offset+size > uint64(len(body)) {
			return "", "", errors.New("ELF program interpreter is truncated")
		}
		interpreter = strings.TrimRight(string(body[offset:offset+size]), "\x00")
		return libcOf(interpreter), interpreter, nil
	}
	return "", "", nil
}

// libcOf classifies one interpreter path. An unknown loader is refused rather
// than guessed: the point of the check is that the platform really carries the
// runtime this artifact links.
func libcOf(interpreter string) string {
	base := interpreter
	if slash := strings.LastIndexByte(base, '/'); slash >= 0 {
		base = base[slash+1:]
	}
	switch {
	case strings.HasPrefix(base, "ld-musl-"):
		return "musl"
	case strings.HasPrefix(base, "ld-linux"), strings.HasPrefix(base, "ld64.so"), base == "ld-elf.so.1":
		return "glibc"
	default:
		return "unknown"
	}
}

// executableMachine reads the platform header of the artifact. It accepts a
// Linux ELF and a Darwin Mach-O; any other container is refused rather than
// treated as "probably fine".
func executableMachine(body []byte, platform Platform) (string, error) {
	switch strings.ToLower(platform.OS) {
	case "linux":
		return elfMachine(body, platform.Arch)
	case "darwin":
		return machoMachine(body, platform.Arch)
	default:
		return "", fmt.Errorf("no platform inspector for %s", platform.OS)
	}
}

// elfMachine reads e_machine from an ELF header and compares it with the
// registered architecture. This is the check that keeps an amd64 file from
// being published as arm64.
func elfMachine(body []byte, arch string) (string, error) {
	if len(body) < 20 || body[0] != 0x7f || body[1] != 'E' || body[2] != 'L' || body[3] != 'F' {
		return "", errors.New("artifact is not an ELF executable")
	}
	var order binary.ByteOrder
	switch body[5] {
	case 1:
		order = binary.LittleEndian
	case 2:
		order = binary.BigEndian
	default:
		return "", errors.New("ELF data encoding is not readable")
	}
	if body[4] != 2 {
		return "", errors.New("artifact is not a 64-bit ELF executable")
	}
	machine := order.Uint16(body[18:20])
	name := elfMachineName(machine)
	if name == "" {
		return "", fmt.Errorf("ELF machine %d is not a supported architecture", machine)
	}
	want := map[string]string{"amd64": "x86-64", "arm64": "aarch64"}[strings.ToLower(arch)]
	if want == "" {
		return "", fmt.Errorf("architecture %q has no ELF mapping", arch)
	}
	if name != want {
		return name, fmt.Errorf("artifact is %s, not %s", name, want)
	}
	return name, nil
}

func elfMachineName(machine uint16) string {
	switch machine {
	case 62:
		return "x86-64"
	case 183:
		return "aarch64"
	case 3:
		return "x86"
	case 40:
		return "arm"
	default:
		return ""
	}
}

// machoMachine reads cputype from a little-endian 64-bit Mach-O header.
func machoMachine(body []byte, arch string) (string, error) {
	if len(body) < 8 {
		return "", errors.New("artifact is not a Mach-O executable")
	}
	if body[0] != 0xcf || body[1] != 0xfa || body[2] != 0xed || body[3] != 0xfe {
		return "", errors.New("artifact is not a 64-bit Mach-O executable")
	}
	machine := binary.LittleEndian.Uint32(body[4:8])
	name := ""
	switch machine {
	case 0x01000007:
		name = "x86-64"
	case 0x0100000c:
		name = "aarch64"
	default:
		return "", fmt.Errorf("Mach-O cpu type %#x is not a supported architecture", machine)
	}
	want := map[string]string{"amd64": "x86-64", "arm64": "aarch64"}[strings.ToLower(arch)]
	if want == "" {
		return "", fmt.Errorf("architecture %q has no Mach-O mapping", arch)
	}
	if name != want {
		return name, fmt.Errorf("artifact is %s, not %s", name, want)
	}
	return name, nil
}
