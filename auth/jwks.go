package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	apperrors "github.com/aupv9/common-go/errors"
)

const (
	defaultJWKSRefreshInterval = 5 * time.Minute
	defaultJWKSKeyTTL          = time.Hour
	defaultJWKSFetchTimeout    = 10 * time.Second
	maxJWKSBodyBytes           = 1 << 20
	minRSAKeyBits              = 2048
)

func defaultJWKSAlgorithms() []string {
	return []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
}

type JWKSConfig struct {
	URL string

	Issuer     string
	Audience   string
	Audiences  []string
	ScopeClaim string

	Algorithms      []string
	Leeway          time.Duration
	AllowMissingExp bool

	KeyTTL          time.Duration
	RefreshInterval time.Duration
	FetchTimeout    time.Duration
	HTTPClient      *http.Client
	Logger          *slog.Logger
}

type JWKSVerifier struct {
	cfg       JWKSConfig
	client    *http.Client
	parserOpt []jwt.ParserOption

	fetchMu sync.Mutex

	mu          sync.RWMutex
	keys        map[string]jwk
	lastRefresh time.Time
	lastAttempt time.Time
}

type jwk struct {
	key any
	alg string
}

func NewJWKSVerifier(ctx context.Context, cfg JWKSConfig) (*JWKSVerifier, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: JWKS URL is required")
	}
	if cfg.ScopeClaim == "" {
		cfg.ScopeClaim = "scope"
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = defaultJWKSRefreshInterval
	}
	if cfg.KeyTTL <= 0 {
		cfg.KeyTTL = defaultJWKSKeyTTL
	}
	if cfg.FetchTimeout <= 0 {
		cfg.FetchTimeout = defaultJWKSFetchTimeout
	}

	algs := cfg.Algorithms
	if len(algs) == 0 {
		algs = defaultJWKSAlgorithms()
	}
	for _, a := range algs {
		if strings.HasPrefix(strings.ToUpper(a), "HS") || strings.EqualFold(a, "none") {
			return nil, fmt.Errorf("auth: algorithm %q is not allowed with JWKS", a)
		}
		if jwt.GetSigningMethod(a) == nil {
			return nil, fmt.Errorf("auth: unknown algorithm %q", a)
		}
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.FetchTimeout}
	}

	v := &JWKSVerifier{
		cfg:    cfg,
		client: client,
		parserOpt: parserOptions(algs, claimRules{
			issuer:          cfg.Issuer,
			audiences:       mergeAudiences(cfg.Audience, cfg.Audiences),
			leeway:          cfg.Leeway,
			allowMissingExp: cfg.AllowMissingExp,
		}),
		keys: map[string]jwk{},
	}
	if err := v.refresh(ctx); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *JWKSVerifier) Verify(ctx context.Context, tokenStr string) (*Principal, error) {
	if tokenStr == "" {
		return nil, apperrors.Unauthorized("UNAUTHENTICATED", "missing access token")
	}

	v.refreshIf(ctx, v.keysExpired)

	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(tokenStr, claims, v.keyFunc(ctx), v.parserOpt...)
	if err != nil {
		return nil, apperrors.Unauthorized("UNAUTHENTICATED", "invalid access token").WithMetadata("reason", err.Error())
	}
	return principalFromClaims(claims, v.cfg.ScopeClaim), nil
}

func (v *JWKSVerifier) keyFunc(ctx context.Context) jwt.Keyfunc {
	return func(token *jwt.Token) (any, error) {
		kid, _ := token.Header["kid"].(string)
		k, ok := v.lookup(kid)
		if !ok {
			v.refreshIf(ctx, v.throttleElapsed)
			k, ok = v.lookup(kid)
		}
		if !ok {
			return nil, fmt.Errorf("auth: no JWKS key for kid %q", kid)
		}
		if k.alg != "" && k.alg != token.Method.Alg() {
			return nil, fmt.Errorf("auth: token alg %q does not match JWKS key alg %q", token.Method.Alg(), k.alg)
		}
		return k.key, nil
	}
}

func (v *JWKSVerifier) lookup(kid string) (jwk, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if kid != "" {
		k, ok := v.keys[kid]
		return k, ok
	}
	if len(v.keys) == 1 {
		for _, k := range v.keys {
			return k, true
		}
	}
	return jwk{}, false
}

func (v *JWKSVerifier) times() (lastRefresh, lastAttempt time.Time) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.lastRefresh, v.lastAttempt
}

func (v *JWKSVerifier) keysExpired(lastRefresh, lastAttempt time.Time) bool {
	return time.Since(lastRefresh) >= v.cfg.KeyTTL && time.Since(lastAttempt) >= v.cfg.RefreshInterval
}

func (v *JWKSVerifier) throttleElapsed(_, lastAttempt time.Time) bool {
	return time.Since(lastAttempt) >= v.cfg.RefreshInterval
}

func (v *JWKSVerifier) refreshIf(ctx context.Context, due func(lastRefresh, lastAttempt time.Time) bool) {
	if !due(v.times()) {
		return
	}
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if !due(v.times()) {
		return
	}
	_ = v.refresh(context.WithoutCancel(ctx))
}

func (v *JWKSVerifier) refresh(ctx context.Context) error {
	fctx, cancel := context.WithTimeout(ctx, v.cfg.FetchTimeout)
	defer cancel()
	keys, err := v.fetch(fctx)

	now := time.Now()
	v.mu.Lock()
	v.lastAttempt = now
	if err == nil {
		v.keys = keys
		v.lastRefresh = now
	}
	v.mu.Unlock()

	if err != nil && v.cfg.Logger != nil {
		v.cfg.Logger.WarnContext(ctx, "jwks refresh failed; keeping previous keys",
			slog.String("url", v.cfg.URL), slog.Any("error", err))
	}
	return err
}

type rawJWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func (v *JWKSVerifier) fetch(ctx context.Context) (map[string]jwk, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.cfg.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("auth: build JWKS request: %w", err)
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: fetch JWKS: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("auth: JWKS endpoint status %d", resp.StatusCode)
	}

	var set struct {
		Keys []rawJWK `json:"keys"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxJWKSBodyBytes)).Decode(&set); err != nil {
		return nil, fmt.Errorf("auth: decode JWKS: %w", err)
	}

	keys := make(map[string]jwk, len(set.Keys))
	for _, raw := range set.Keys {
		k, err := raw.parse()
		if err != nil {
			continue
		}
		keys[raw.Kid] = k
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("auth: no usable signing keys in JWKS")
	}
	return keys, nil
}

func (r rawJWK) parse() (jwk, error) {
	if r.Use != "" && r.Use != "sig" {
		return jwk{}, fmt.Errorf("key use %q is not sig", r.Use)
	}
	var (
		key any
		err error
	)
	switch r.Kty {
	case "RSA":
		key, err = rsaPublicKey(r.N, r.E)
	case "EC":
		key, err = ecPublicKey(r.Crv, r.X, r.Y)
	case "OKP":
		key, err = okpPublicKey(r.Crv, r.X)
	default:
		return jwk{}, fmt.Errorf("unsupported kty %q", r.Kty)
	}
	if err != nil {
		return jwk{}, err
	}
	return jwk{key: key, alg: r.Alg}, nil
}

func decodeB64URL(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

func rsaPublicKey(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := decodeB64URL(nB64)
	if err != nil {
		return nil, fmt.Errorf("decode modulus: %w", err)
	}
	eBytes, err := decodeB64URL(eB64)
	if err != nil {
		return nil, fmt.Errorf("decode exponent: %w", err)
	}
	if len(eBytes) == 0 || len(eBytes) > 4 {
		return nil, fmt.Errorf("invalid exponent length %d", len(eBytes))
	}
	var e uint64
	for _, b := range eBytes {
		e = e<<8 | uint64(b)
	}
	if e < 3 || e%2 == 0 || e > 1<<31-1 {
		return nil, fmt.Errorf("invalid exponent %d", e)
	}
	n := new(big.Int).SetBytes(nBytes)
	if n.BitLen() < minRSAKeyBits {
		return nil, fmt.Errorf("RSA key too small: %d bits", n.BitLen())
	}
	return &rsa.PublicKey{N: n, E: int(e)}, nil
}

func ecPublicKey(crv, xB64, yB64 string) (*ecdsa.PublicKey, error) {
	var (
		curve elliptic.Curve
		size  int
	)
	switch crv {
	case "P-256":
		curve, size = elliptic.P256(), 32
	case "P-384":
		curve, size = elliptic.P384(), 48
	case "P-521":
		curve, size = elliptic.P521(), 66
	default:
		return nil, fmt.Errorf("unsupported EC curve %q", crv)
	}
	x, err := decodeB64URL(xB64)
	if err != nil {
		return nil, fmt.Errorf("decode x: %w", err)
	}
	y, err := decodeB64URL(yB64)
	if err != nil {
		return nil, fmt.Errorf("decode y: %w", err)
	}
	if len(x) > size || len(y) > size {
		return nil, fmt.Errorf("EC coordinate too long for %s", crv)
	}
	point := make([]byte, 1+2*size)
	point[0] = 4
	copy(point[1+size-len(x):1+size], x)
	copy(point[1+2*size-len(y):], y)
	return ecdsa.ParseUncompressedPublicKey(curve, point)
}

func okpPublicKey(crv, xB64 string) (ed25519.PublicKey, error) {
	if crv != "Ed25519" {
		return nil, fmt.Errorf("unsupported OKP curve %q", crv)
	}
	x, err := decodeB64URL(xB64)
	if err != nil {
		return nil, fmt.Errorf("decode x: %w", err)
	}
	if len(x) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid Ed25519 key length %d", len(x))
	}
	return ed25519.PublicKey(x), nil
}
