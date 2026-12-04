package auth_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aupv9/common-go/auth"
	"github.com/golang-jwt/jwt/v5"
)

// keySet là JWKS endpoint giả lập: đổi được bộ key hoặc ép lỗi lúc chạy, đếm
// số lần được gọi.
type keySet struct {
	mu   sync.Mutex
	keys []map[string]string
	fail bool
	hits atomic.Int32
	srv  *httptest.Server
}

func newKeySet(t *testing.T, keys ...map[string]string) *keySet {
	t.Helper()
	ks := &keySet{keys: keys}
	ks.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ks.hits.Add(1)
		ks.mu.Lock()
		defer ks.mu.Unlock()
		if ks.fail {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": ks.keys})
	}))
	t.Cleanup(ks.srv.Close)
	return ks
}

func (ks *keySet) set(keys ...map[string]string) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	ks.keys = keys
}

func (ks *keySet) setFail(fail bool) {
	ks.mu.Lock()
	defer ks.mu.Unlock()
	ks.fail = fail
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func rsaJWK(key *rsa.PrivateKey, kid string) map[string]string {
	return map[string]string{
		"kty": "RSA", "kid": kid,
		"n": b64(key.PublicKey.N.Bytes()),
		"e": b64(big.NewInt(int64(key.PublicKey.E)).Bytes()),
	}
}

func ecJWK(t *testing.T, key *ecdsa.PrivateKey, kid, crv string) map[string]string {
	t.Helper()
	point, err := key.PublicKey.Bytes() // 0x04 || X || Y
	if err != nil {
		t.Fatalf("ecdsa public bytes: %v", err)
	}
	size := (len(point) - 1) / 2
	return map[string]string{
		"kty": "EC", "kid": kid, "crv": crv,
		"x": b64(point[1 : 1+size]),
		"y": b64(point[1+size:]),
	}
}

func edJWK(pub ed25519.PublicKey, kid string) map[string]string {
	return map[string]string{"kty": "OKP", "kid": kid, "crv": "Ed25519", "x": b64(pub)}
}

func signWith(t *testing.T, method jwt.SigningMethod, key any, kid string) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, jwt.MapClaims{"sub": "u", "exp": time.Now().Add(time.Hour).Unix()})
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return s
}

func mustRSA(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}
	return k
}

// TestJWKSRevokedKeyStopsBeingTrusted: IdP gỡ key khỏi JWKS → sau KeyTTL key đó
// không còn được tin, dù token mang kid đã biết (trước đây được tin mãi mãi).
func TestJWKSRevokedKeyStopsBeingTrusted(t *testing.T) {
	oldKey, newKey := mustRSA(t), mustRSA(t)
	ks := newKeySet(t, rsaJWK(oldKey, "old"))

	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{
		URL: ks.srv.URL, KeyTTL: 20 * time.Millisecond, RefreshInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	oldTok := signWith(t, jwt.SigningMethodRS256, oldKey, "old")
	if _, err := v.Verify(context.Background(), oldTok); err != nil {
		t.Fatalf("old key before revoke: %v", err)
	}

	ks.set(rsaJWK(newKey, "new")) // thu hồi "old"
	time.Sleep(30 * time.Millisecond)

	if _, err := v.Verify(context.Background(), oldTok); err == nil {
		t.Fatal("revoked key still trusted after KeyTTL")
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, newKey, "new")); err != nil {
		t.Fatalf("new key: %v", err)
	}
}

// TestJWKSUnknownKidSingleFetch: nhiều request đồng thời cùng gặp kid mới chỉ gây
// một lần gọi JWKS, và tất cả verify thành công sau khi tải.
func TestJWKSUnknownKidSingleFetch(t *testing.T) {
	k1, k2 := mustRSA(t), mustRSA(t)
	ks := newKeySet(t, rsaJWK(k1, "k1"))

	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{
		URL: ks.srv.URL, RefreshInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	ks.set(rsaJWK(k1, "k1"), rsaJWK(k2, "k2")) // IdP xoay key
	time.Sleep(30 * time.Millisecond)          // qua throttle

	tok := signWith(t, jwt.SigningMethodRS256, k2, "k2")
	var wg sync.WaitGroup
	var failures atomic.Int32
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := v.Verify(context.Background(), tok); err != nil {
				failures.Add(1)
			}
		}()
	}
	wg.Wait()

	if n := failures.Load(); n != 0 {
		t.Errorf("%d concurrent verifications failed", n)
	}
	if hits := ks.hits.Load(); hits != 2 { // 1 lúc khởi tạo + 1 lần tải lại
		t.Errorf("JWKS hits = %d, want 2", hits)
	}
}

// TestJWKSFailedRefreshIsThrottled: IdP lỗi → token mang kid lạ không khiến mỗi
// request đều gọi JWKS (trước đây mốc throttle chỉ cập nhật khi thành công).
func TestJWKSFailedRefreshIsThrottled(t *testing.T) {
	key := mustRSA(t)
	ks := newKeySet(t, rsaJWK(key, "k1"))

	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{
		URL: ks.srv.URL, RefreshInterval: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	ks.setFail(true)
	time.Sleep(350 * time.Millisecond)

	tok := signWith(t, jwt.SigningMethodRS256, key, "unknown-kid")
	for i := 0; i < 20; i++ {
		if _, err := v.Verify(context.Background(), tok); err == nil {
			t.Fatal("expected error for unknown kid")
		}
	}
	if hits := ks.hits.Load(); hits != 2 { // 1 lúc khởi tạo + 1 lần thử lỗi
		t.Errorf("JWKS hits = %d, want 2", hits)
	}

	// Key đã biết vẫn verify được bằng bộ key cũ khi IdP lỗi.
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, key, "k1")); err != nil {
		t.Errorf("known key during IdP outage: %v", err)
	}
}

// TestJWKSRefreshSurvivesCanceledRequest: client huỷ request không làm hỏng lần
// tải JWKS dùng chung.
func TestJWKSRefreshSurvivesCanceledRequest(t *testing.T) {
	k1, k2 := mustRSA(t), mustRSA(t)
	ks := newKeySet(t, rsaJWK(k1, "k1"))
	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{
		URL: ks.srv.URL, RefreshInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	ks.set(rsaJWK(k2, "k2"))
	time.Sleep(5 * time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := v.Verify(ctx, signWith(t, jwt.SigningMethodRS256, k2, "k2")); err != nil {
		t.Fatalf("Verify with canceled ctx: %v", err)
	}
}

func TestJWKSKeyTypes(t *testing.T) {
	ec256, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ec384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	edPub, edPriv, _ := ed25519.GenerateKey(rand.Reader)
	rsaKey := mustRSA(t)

	ks := newKeySet(t,
		ecJWK(t, ec256, "es256", "P-256"),
		ecJWK(t, ec384, "es384", "P-384"),
		edJWK(edPub, "ed"),
		rsaJWK(rsaKey, "rsa"),
	)
	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}

	tests := []struct {
		name   string
		method jwt.SigningMethod
		key    any
		kid    string
	}{
		{"ES256", jwt.SigningMethodES256, ec256, "es256"},
		{"ES384", jwt.SigningMethodES384, ec384, "es384"},
		{"EdDSA", jwt.SigningMethodEdDSA, edPriv, "ed"},
		{"PS256", jwt.SigningMethodPS256, rsaKey, "rsa"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := v.Verify(context.Background(), signWith(t, tt.method, tt.key, tt.kid)); err != nil {
				t.Errorf("Verify: %v", err)
			}
		})
	}
}

// TestJWKSKeyAlgMustMatch: JWK khai báo alg → token dùng alg khác bị từ chối.
func TestJWKSKeyAlgMustMatch(t *testing.T) {
	key := mustRSA(t)
	jwk := rsaJWK(key, "k1")
	jwk["alg"] = "RS512"
	ks := newKeySet(t, jwk)

	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, key, "k1")); err == nil {
		t.Error("RS256 token accepted by RS512-only key")
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS512, key, "k1")); err != nil {
		t.Errorf("RS512 token: %v", err)
	}
}

// TestJWKSSkipsUnusableKeys: key use=enc và RSA < 2048 bit bị bỏ qua; nếu không
// còn key nào dùng được thì khởi tạo lỗi.
func TestJWKSSkipsUnusableKeys(t *testing.T) {
	good := mustRSA(t)
	weak, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatalf("weak key: %v", err)
	}
	enc := rsaJWK(good, "enc")
	enc["use"] = "enc"

	ks := newKeySet(t, enc, rsaJWK(weak, "weak"))
	if _, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL}); err == nil {
		t.Fatal("expected error when JWKS has no usable signing key")
	}

	ks.set(enc, rsaJWK(weak, "weak"), rsaJWK(good, "sig"))
	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, weak, "weak")); err == nil {
		t.Error("token signed by weak RSA key accepted")
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, good, "enc")); err == nil {
		t.Error("token verified with use=enc key")
	}
	if _, err := v.Verify(context.Background(), signWith(t, jwt.SigningMethodRS256, good, "sig")); err != nil {
		t.Errorf("good key: %v", err)
	}
}

func TestJWKSRejectsSymmetricAlgorithms(t *testing.T) {
	ks := newKeySet(t, rsaJWK(mustRSA(t), "k1"))
	for _, alg := range []string{"HS256", "none", "XX999"} {
		_, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL, Algorithms: []string{alg}})
		if err == nil {
			t.Errorf("Algorithms=[%s] accepted", alg)
		}
	}
}

func TestJWKSRequiresExp(t *testing.T) {
	key := mustRSA(t)
	ks := newKeySet(t, rsaJWK(key, "k1"))
	v, err := auth.NewJWKSVerifier(context.Background(), auth.JWKSConfig{URL: ks.srv.URL})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{"sub": "u"})
	tok.Header["kid"] = "k1"
	s, _ := tok.SignedString(key)
	if _, err := v.Verify(context.Background(), s); err == nil {
		t.Error("token without exp accepted")
	}
}
