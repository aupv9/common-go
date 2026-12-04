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

// Giá trị mặc định và giới hạn của JWKSVerifier.
const (
	defaultJWKSRefreshInterval = 5 * time.Minute
	defaultJWKSKeyTTL          = time.Hour
	defaultJWKSFetchTimeout    = 10 * time.Second
	// maxJWKSBodyBytes chặn kích thước response JWKS (endpoint lỗi/độc trả body khổng lồ).
	maxJWKSBodyBytes = 1 << 20
	// minRSAKeyBits: key RSA nhỏ hơn bị bỏ qua (1024-bit không còn an toàn).
	minRSAKeyBits = 2048
)

// defaultJWKSAlgorithms là các thuật toán bất đối xứng được nhận mặc định.
func defaultJWKSAlgorithms() []string {
	return []string{"RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"}
}

// JWKSConfig cấu hình JWKSVerifier (xác thực JWT bằng key công khai lấy từ JWKS
// endpoint, hỗ trợ xoay và thu hồi key — phù hợp OIDC provider).
type JWKSConfig struct {
	URL string // JWKS endpoint (vd https://issuer/.well-known/jwks.json)

	Issuer string // validate iss (rỗng = bỏ qua)
	// Audience/Audiences: token phải chứa ÍT NHẤT MỘT audience trong tập gộp
	// (cả hai rỗng = bỏ qua).
	Audience   string
	Audiences  []string
	ScopeClaim string // claim chứa scope (mặc định "scope")

	// Algorithms giới hạn thuật toán ký được nhận (mặc định RS*, PS*, ES*,
	// EdDSA). HS* và "none" bị từ chối lúc khởi tạo: JWKS chỉ chứa key công khai.
	Algorithms []string
	// Leeway là độ lệch đồng hồ cho phép khi kiểm exp/nbf/iat (mặc định 0).
	Leeway time.Duration
	// AllowMissingExp cho phép token không có "exp" (mặc định false = từ chối).
	AllowMissingExp bool

	// KeyTTL là tuổi tối đa của bộ key đã tải. Quá hạn thì lần Verify kế tiếp tải
	// lại, nên key bị IdP gỡ khỏi JWKS (thu hồi) hết được tin sau tối đa KeyTTL.
	// Tải lại lỗi → giữ bộ key cũ (ưu tiên availability) và thử lại sau
	// RefreshInterval. Mặc định 1 giờ.
	KeyTTL time.Duration
	// RefreshInterval là khoảng tối thiểu giữa hai lần tải JWKS, tính cả lần lỗi:
	// token mang kid lạ hoặc IdP đang sự cố không khiến mỗi request đều gọi
	// endpoint. Mặc định 5 phút.
	RefreshInterval time.Duration
	// FetchTimeout là hạn của mỗi lần tải JWKS (mặc định 10s).
	FetchTimeout time.Duration
	// HTTPClient gọi JWKS (mặc định client riêng có Timeout = FetchTimeout).
	HTTPClient *http.Client
	// Logger (tuỳ chọn) ghi cảnh báo khi tải lại JWKS lỗi; nil = không log.
	Logger *slog.Logger
}

// JWKSVerifier xác minh JWT bằng key lấy từ JWKS. Key được tải lại khi quá
// KeyTTL (thu hồi) hoặc khi gặp kid lạ (xoay key); mọi lần tải đều qua throttle
// RefreshInterval và chỉ một goroutine tải tại một thời điểm.
type JWKSVerifier struct {
	cfg       JWKSConfig
	client    *http.Client
	parserOpt []jwt.ParserOption

	// fetchMu tuần tự hoá việc tải JWKS: nhiều request cùng gặp kid lạ chỉ gây
	// MỘT lần gọi endpoint; goroutine chờ sau kiểm tra lại điều kiện rồi bỏ qua.
	fetchMu sync.Mutex

	mu          sync.RWMutex
	keys        map[string]jwk
	lastRefresh time.Time // lần tải THÀNH CÔNG gần nhất (tính KeyTTL)
	lastAttempt time.Time // lần tải gần nhất, thành công hay lỗi (tính throttle)
}

// jwk là public key đã parse từ JWKS kèm "alg" mà IdP khai báo (nếu có).
type jwk struct {
	key any    // *rsa.PublicKey | *ecdsa.PublicKey | ed25519.PublicKey
	alg string // rỗng = không ràng buộc thuật toán
}

// NewJWKSVerifier tạo verifier và nạp key lần đầu (fail nếu không lấy được JWKS
// hoặc cấu hình thuật toán không hợp lệ).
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

// Verify parse + validate token. Bộ key quá KeyTTL được tải lại trước; key chọn
// theo "kid" trong header, kid lạ thì tải lại JWKS (có throttle) rồi tra lại.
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
			// kid lạ (thường do IdP vừa xoay key) → tải lại (có throttle) rồi tra lại.
			v.refreshIf(ctx, v.throttleElapsed)
			k, ok = v.lookup(kid)
		}
		if !ok {
			return nil, fmt.Errorf("auth: no JWKS key for kid %q", kid)
		}
		// IdP khai báo alg cho key → token phải dùng đúng alg đó.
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
	// Không có kid: nếu chỉ có 1 key thì dùng nó.
	if len(v.keys) == 1 {
		for _, k := range v.keys {
			return k, true
		}
	}
	return jwk{}, false
}

// times trả mốc tải thành công và mốc thử tải gần nhất.
func (v *JWKSVerifier) times() (lastRefresh, lastAttempt time.Time) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.lastRefresh, v.lastAttempt
}

// keysExpired: bộ key quá KeyTTL và đã qua throttle kể từ lần thử gần nhất.
func (v *JWKSVerifier) keysExpired(lastRefresh, lastAttempt time.Time) bool {
	return time.Since(lastRefresh) >= v.cfg.KeyTTL && time.Since(lastAttempt) >= v.cfg.RefreshInterval
}

// throttleElapsed: đã qua RefreshInterval kể từ lần thử tải gần nhất.
func (v *JWKSVerifier) throttleElapsed(_, lastAttempt time.Time) bool {
	return time.Since(lastAttempt) >= v.cfg.RefreshInterval
}

// refreshIf tải lại JWKS khi due đúng. Chỉ một goroutine tải tại một thời điểm;
// goroutine chờ sau kiểm tra lại due (lần tải vừa xong đã cập nhật mốc) nên
// không gọi trùng. Lỗi tải không trả ra: bộ key cũ vẫn dùng, kid không có thì
// keyFunc báo lỗi.
func (v *JWKSVerifier) refreshIf(ctx context.Context, due func(lastRefresh, lastAttempt time.Time) bool) {
	if !due(v.times()) {
		return
	}
	v.fetchMu.Lock()
	defer v.fetchMu.Unlock()
	if !due(v.times()) {
		return
	}
	// Tách khỏi việc huỷ của request: một client ngắt kết nối không được làm hỏng
	// lần tải dùng chung (và đốt mất cửa sổ throttle). Hạn do FetchTimeout lo.
	_ = v.refresh(context.WithoutCancel(ctx))
}

// refresh tải JWKS và thay bộ key nếu thành công; luôn cập nhật lastAttempt.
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

// rawJWK là một key trong JWKS (RFC 7517/7518/8037), chỉ các trường cần dùng.
type rawJWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`   // RSA modulus
	E   string `json:"e"`   // RSA exponent
	Crv string `json:"crv"` // EC/OKP curve
	X   string `json:"x"`
	Y   string `json:"y"`
}

// fetch tải và parse JWKS. Key không dùng được (kty/curve lạ, use=enc, RSA quá
// nhỏ, dữ liệu hỏng) bị bỏ qua để một key lỗi không làm hỏng cả bộ; lỗi chỉ khi
// không còn key nào dùng được.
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

// parse dựng public key từ JWK theo kty.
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

// decodeB64URL giải base64url (RFC 7515), chấp nhận cả khi IdP lỡ thêm padding.
func decodeB64URL(s string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
}

// rsaPublicKey dựng *rsa.PublicKey từ modulus (n) và exponent (e) base64url.
func rsaPublicKey(nB64, eB64 string) (*rsa.PublicKey, error) {
	nBytes, err := decodeB64URL(nB64)
	if err != nil {
		return nil, fmt.Errorf("decode modulus: %w", err)
	}
	eBytes, err := decodeB64URL(eB64)
	if err != nil {
		return nil, fmt.Errorf("decode exponent: %w", err)
	}
	// E thường là 3 byte (AQAB = 65537); giới hạn 4 byte và vừa int32.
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

// ecPublicKey dựng *ecdsa.PublicKey từ toạ độ x/y base64url; kiểm điểm nằm trên
// curve (ParseUncompressedPublicKey từ chối điểm không hợp lệ).
func ecPublicKey(crv, xB64, yB64 string) (*ecdsa.PublicKey, error) {
	var (
		curve elliptic.Curve
		size  int // số byte mỗi toạ độ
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
	// Điểm dạng uncompressed: 0x04 || X || Y, mỗi toạ độ pad trái đủ size byte.
	point := make([]byte, 1+2*size)
	point[0] = 4
	copy(point[1+size-len(x):1+size], x)
	copy(point[1+2*size-len(y):], y)
	return ecdsa.ParseUncompressedPublicKey(curve, point)
}

// okpPublicKey dựng ed25519.PublicKey từ JWK kty=OKP (RFC 8037).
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
