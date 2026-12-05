package cache

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrLockNotAcquired trả về khi không giành được lock (đã có process khác giữ).
var ErrLockNotAcquired = errors.New("cache: lock not acquired")

// ErrLockLost trả về khi refresh nhưng lock không còn do mình giữ (hết hạn hoặc
// bị process khác chiếm).
var ErrLockLost = errors.New("cache: lock lost")

// Lock là một distributed lock đã giành được; giữ token để chỉ chủ sở hữu mới
// release/refresh được (tránh tác động nhầm lock của process khác).
//
// Lock dựa trên TTL nên có thể mất mà chủ cũ không biết (GC pause, mạng chậm vượt
// TTL). Để downstream chặn thao tác của chủ cũ, truyền Fence() kèm mỗi lần ghi và
// để downstream từ chối số nhỏ hơn số lớn nhất nó đã thấy (fencing token).
type Lock struct {
	rdb   redis.UniversalClient
	key   string
	token string
	fence int64
	ttl   time.Duration
}

// Token trả định danh ngẫu nhiên của lần giữ lock này — dùng để nhận diện chủ sở
// hữu (Release/Refresh). KHÔNG phải fencing token: hai token không so sánh được
// với nhau; dùng Fence().
func (l *Lock) Token() string { return l.token }

// Fence trả fencing token: số tăng dần nghiêm ngặt theo mỗi lần giành được lock
// cùng key (lần giữ sau luôn có số lớn hơn lần giữ trước). Bộ đếm lưu ở key
// "{<key>}:fence" (cùng hash slot với key khi chạy cluster), không có TTL.
//
// Tính đơn điệu dựa trên dữ liệu Redis: nếu Redis mất dữ liệu (restart không
// persistence, failover mất write chưa replicate) bộ đếm có thể lùi lại — cần
// AOF/replication phù hợp nếu downstream dựa vào fencing để đảm bảo đúng đắn.
func (l *Lock) Fence() int64 { return l.fence }

// Key trả khoá lock.
func (l *Lock) Key() string { return l.key }

// acquireScript giành lock (SET NX PX) và, chỉ khi giành được, tăng bộ đếm
// fencing — atomic trong một script nên không có hai lần giữ chung một số.
// Trả số fencing mới, hoặc 0 nếu lock đang bị giữ.
var acquireScript = redis.NewScript(`
if redis.call("set", KEYS[1], ARGV[1], "NX", "PX", ARGV[2]) then
	return redis.call("incr", KEYS[2])
end
return 0`)

// releaseScript đảm bảo chỉ xoá key nếu value khớp token (atomic check-and-del).
var releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
else
	return 0
end`)

// refreshScript gia hạn TTL chỉ khi vẫn do mình giữ (atomic check-and-pexpire).
var refreshScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("pexpire", KEYS[1], ARGV[2])
else
	return 0
end`)

// AcquireLock thử giành lock key trong ttl bằng SET NX PX, đồng thời cấp fencing
// token (xem Lock.Fence). Trả ErrLockNotAcquired nếu key đã bị giữ. ttl phải
// từ 1ms trở lên (lock không hạn sẽ kẹt mãi nếu chủ sở hữu chết).
func AcquireLock(ctx context.Context, rdb redis.UniversalClient, key string, ttl time.Duration) (*Lock, error) {
	if ttl < time.Millisecond {
		return nil, fmt.Errorf("cache: lock ttl must be at least 1ms, got %v", ttl)
	}
	token, err := newToken()
	if err != nil {
		return nil, err
	}
	fence, err := acquireScript.Run(ctx, rdb, []string{key, fenceKey(key)}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return nil, err
	}
	if fence == 0 {
		return nil, ErrLockNotAcquired
	}
	return &Lock{rdb: rdb, key: key, token: token, fence: fence, ttl: ttl}, nil
}

// fenceKey trả key bộ đếm fencing nằm cùng hash slot với key (Redis Cluster yêu
// cầu mọi key của một script cùng slot). Key đã có hash tag hợp lệ ("{...}" khác
// rỗng) → giữ nguyên tag; ngược lại bọc cả key làm tag, vì slot của "{key}" bằng
// slot của "key". (Key chứa "}" mà không có tag hợp lệ thì không ghép cùng slot
// được — trên cluster hãy đặt hash tag cho key lock.)
func fenceKey(key string) string {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			return key + ":fence"
		}
	}
	return "{" + key + "}:fence"
}

// Release giải phóng lock (chỉ khi vẫn do mình giữ).
func (l *Lock) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, l.rdb, []string{l.key}, l.token).Err()
}

// Refresh gia hạn TTL của lock về l.ttl (chỉ khi vẫn do mình giữ). Trả
// ErrLockLost nếu lock đã mất (token không khớp / đã hết hạn).
func (l *Lock) Refresh(ctx context.Context) error {
	res, err := refreshScript.Run(ctx, l.rdb, []string{l.key}, l.token, l.ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if res == 0 {
		return ErrLockLost
	}
	return nil
}

// Watchdog tự gia hạn lock định kỳ (mỗi ttl/3) tới khi ctx huỷ hoặc lock mất.
// Trả về hàm stop để dừng watchdog (gọi khi xong việc, thường defer). Dùng khi
// thời gian giữ lock không đoán trước được.
//
//	lock, _ := cache.AcquireLock(ctx, rdb, key, 30*time.Second)
//	stop := lock.Watchdog(ctx, nil)
//	defer stop()
//	defer lock.Release(context.Background())
func (l *Lock) Watchdog(ctx context.Context, onLost func(error)) (stop func()) {
	interval := l.ttl / 3
	if interval <= 0 {
		interval = time.Second
	}
	wctx, cancel := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-ticker.C:
				if err := l.Refresh(wctx); err != nil {
					if onLost != nil {
						onLost(err)
					}
					return
				}
			}
		}
	}()
	return cancel
}

func newToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
