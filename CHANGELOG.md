# Changelog

Tất cả thay đổi đáng chú ý của `common-go` được ghi tại đây.
Định dạng theo [Keep a Changelog](https://keepachangelog.com/), versioning theo [SemVer](https://semver.org/).

## [Unreleased]

### Fixed (eventbus — retry-topic có độ trễ)
- **`AsyncRetry` không còn là vòng lặp nóng:** trước đây message ở retry-topic được đọc lại ngay, nên `RetryMax` lần thử cháy hết trong vài mili giây và message vào DLQ trước khi sự cố tạm thời (downstream restart, mạng chập chờn) kịp qua. Giờ message đẩy sang retry-topic mang header `x-retry-not-before` (Unix ms) = lúc đẩy + `AsyncRetryDelay`; consumer chờ tới hạn rồi mới gọi handler. Việc chờ chỉ chặn partition của retry-topic, không chặn topic gốc. Độ trễ cố định nên message trong retry-topic tới hạn đúng theo thứ tự offset. Thời gian chờ bị chặn trên bởi `AsyncRetryDelay` của consumer (header sai hoặc đồng hồ lệch không giữ partition quá lâu).
- Config mới `kafka.Config.AsyncRetryDelay` / `eventbus.async_retry_delay` (`APP_EVENTBUS__ASYNC_RETRY_DELAY`), mặc định **5s**. **Thay đổi hành vi:** service đang bật `async_retry` sẽ thấy mỗi lần retry cách nhau 5s (trước đây ~0); với `RetryMax` 3, message vào DLQ sau ~15s thay vì ngay lập tức.
- **`Subscriber.Close` không còn treo:** Close ngắt mọi lượt chờ (chờ tới hạn retry, backoff giữa các lần retry inline, thử lại việc đẩy retry-topic/DLQ) kể cả khi ctx truyền vào `Subscribe` không bao giờ huỷ. Trước đây nếu broker không nhận được message DLQ, Close chờ vô hạn. Handler đang chạy vẫn được chạy xong.
- **Shutdown không đẩy DLQ sớm:** message lỗi đúng lúc shutdown (ctx huỷ hoặc Close) không còn bị đẩy sang retry-topic/DLQ, chỉ không commit để được giao lại sau restart. Trước đây lượt retry inline bị ngắt giữa chừng có thể khiến message vào DLQ khi chưa thử đủ.

### Fixed (gRPC — một error model cho hai transport)
- **gRPC không còn làm mất mã lỗi:** `Code` và `Metadata` của `AppError` đi kèm status dưới dạng chi tiết `errdetails.ErrorInfo` (`Reason` = Code, `Domain` = `app.name`, metadata đổi sang chuỗi — kiểu khác chuỗi mã hoá JSON), giống error body của HTTP. Client gọi `grpcserver.ErrorFromStatus(err)` để lấy lại `*errors.AppError` (Kind suy từ gRPC code; không có ErrorInfo thì Code là tên code dạng `NOT_FOUND`). Option `grpcserver.WithErrorDomain`.
- **Không lộ lỗi nội bộ qua gRPC:** `AppError` bọc một lỗi gRPC của tầng dưới (Cause) trước đây bị thay bằng status của tầng dưới, kèm message là toàn bộ chuỗi lỗi nội bộ. Giờ `AppError` được ưu tiên; status trả thẳng (hoặc wrap bằng `fmt.Errorf`) vẫn giữ nguyên, với message gốc.
- `context.Canceled`/`DeadlineExceeded` trả `Canceled`/`DeadlineExceeded` thay vì `Internal` (log mức warn thay vì error).

### Fixed (graceful shutdown trên Kubernetes)
- **Drain trước khi dừng:** khi app dừng, `httpserver`/`grpcserver` module gọi `health.Registry.Drain` trước `Shutdown`: `/readyz` trả 503 (`"reason":"draining"`), gRPC health chuyển NOT_SERVING (cả với client đang `Watch`), HTTP tắt keep-alive, rồi chờ `health.drain_delay` trong khi vẫn phục vụ request tới muộn. Config mới `health.drain_delay` (`APP_HEALTH__DRAIN_DELAY`, mặc định `0` = không chờ, giữ hành vi cũ; trên k8s nên đặt 5–10s). API mới: `health.WithDrainDelay`, `Registry.Drain`/`OnDrain`/`Draining`/`Ready`, `health.ErrDraining`.
- **gRPC health nối với `health.Registry`** (DESIGN §6.8): `Check` cho service `""` chạy các checker của readiness. `grpcserver.Module` tự nối khi app có Registry; standalone dùng `grpcserver.WithHealthRegistry`. **Thay đổi hành vi:** gRPC health trả NOT_SERVING khi một checker của `/readyz` down (trước đây luôn SERVING khi server chạy).

### Fixed (cache — lock & kết nối Redis doanh nghiệp)
- **Fencing token thật:** `Lock.Fence()` (int64) tăng dần nghiêm ngặt qua mỗi lần giành lock cùng key — downstream so sánh được để từ chối thao tác của chủ cũ. `AcquireLock` giờ chạy một Lua script (SET NX PX + INCR, atomic); bộ đếm lưu ở key `{<key>}:fence` (cùng hash slot trên cluster, không TTL — mỗi key lock để lại một key nhỏ). `Lock.Token()` vẫn còn nhưng chỉ là định danh chủ sở hữu, **không** phải fencing token. **Thay đổi hành vi:** `ttl` < 1ms bị từ chối (trước đây `ttl = 0` tạo lock không bao giờ hết hạn).
- **Redis managed/HA:** `cache.Config` và config `cache.*` thêm `username` (ACL), `tls.*` (`tlsconfig.ClientConfig`: CA riêng, mTLS, ServerName), `master_name` + `sentinel_username`/`sentinel_password` (Sentinel), `cluster_mode` (cluster qua một configuration endpoint, vd ElastiCache). Mật khẩu sentinel hỗ trợ `file:` và được che khi log. Cấu hình TLS sai → fail startup.
- `cache.addrs` từ env CSV (`APP_CACHE__ADDRS="h1:6379,h2:6379"`) được tách đúng thành danh sách (trước đây thành một địa chỉ hỏng).

### Changed (outbox — message độc, dọn bảng, thứ tự khi nhiều replica)
- **BREAKING (vận hành) — schema outbox mới:** chạy lại `postgres.Schema` dưới dạng một migration MỚI trước khi deploy bản này. Schema idempotent: thêm cột `attempts`, `last_error`, `failed_at` và thay index `idx_outbox_unpublished` bằng `idx_outbox_pending`, không mất dữ liệu. Nếu chưa chạy, relay báo lỗi cột không tồn tại và đứng lại (message không mất, nhưng không được publish).
- **Message độc không còn chặn cả outbox:** `eventbus.ErrPermanent` (mới) đánh dấu lỗi do chính message; driver Kafka bọc nó quanh `MessageSizeTooLarge`, `RecordListTooLarge`, `InvalidRecord`, `InvalidTopic` và `MessageTooLargeError` phía client. Relay cách ly message đó (`failed_at`, giữ lại để điều tra) rồi publish tiếp; lỗi tạm thời (broker sập) vẫn dừng batch để giữ thứ tự. Mỗi lần thất bại tăng `attempts` và lưu `last_error`. `WithMaxAttempts(n)` cách ly cả lỗi tạm thời sau n lần (mặc định tắt). `postgres.Store.Requeue(ids...)` đưa message đã cách ly về hàng đợi sau khi sửa nguyên nhân.
- **Bảng outbox không còn phình vô hạn:** relay xoá message ĐÃ publish cũ hơn `WithRetention` (mặc định 7 ngày; `WithRetention(0)` để giữ mãi), theo lô 1000 row, tối đa mỗi phút một lượt. Message chưa publish hoặc đã cách ly không bao giờ bị xoá. Interface tuỳ chọn `outbox.Purger`; `Relay.PurgeOnce` để dọn thủ công. **Thay đổi hành vi:** message đã publish quá 7 ngày sẽ bị xoá.
- **Giữ thứ tự khi chạy nhiều replica:** trước đây mỗi replica khoá một lô khác nhau (`SKIP LOCKED`) và publish song song nên message cùng key có thể ra Kafka sai thứ tự. Store Postgres giờ giành advisory lock theo transaction: tại một thời điểm chỉ một relay chạy trên toàn cluster. `postgres.NewStore(pool, postgres.WithConcurrentRelays())` để tắt khi không cần thứ tự.
- Relay chạy lượt kế tiếp ngay khi lượt trước đầy batch (xả backlog trong một chu kỳ thay vì một batch mỗi chu kỳ).
- Hợp đồng `outbox.Store` mở rộng: `Message.Attempts`, `outbox.ErrQuarantine`/`outbox.Quarantine`; `RunStoreContract` thêm kiểm cách ly, đếm số lần thử và dọn bảng (nếu Store implement `Purger`).

### Fixed (eventbus — độ tin cậy)
- **Handler panic không còn làm sập process:** panic trong handler Kafka được chuyển thành lỗi (log kèm stack) và đi đường retry → retry-topic/DLQ như mọi lỗi khác.
- **Consumer không còn chết im lặng:** lỗi `FetchMessage` (vd group coordinator chưa sẵn sàng) được thử lại với backoff 100ms→5s thay vì kết thúc goroutine. Log lỗi nội bộ của kafka-go (mất kết nối, lỗi group) giờ đi ra slog thay vì bị bỏ.
- **Không mất message khi đẩy DLQ/retry-topic lỗi:** trước đây message chỉ "không commit" rồi reader đọc tiếp; commit của message sau vượt qua offset và message lỗi bị mất. Giờ consumer chặn partition và thử lại việc đẩy cho tới khi thành công; nếu shutdown giữa chừng thì không commit (message được giao lại sau restart).
- **Publish nhanh ~80 lần:** writer đặt `BatchTimeout` 10ms (kafka-go mặc định 1s khiến mỗi `Publish` đồng bộ chờ ~1s). Đo với broker thật: 20 lần publish tuần tự 20.08s → 0.25s. Outbox relay hưởng lợi trực tiếp.
- `eventbus.brokers` từ env CSV (`APP_EVENTBUS__BROKERS="a:9092,b:9092"`) được tách đúng thành danh sách.

### Added (eventbus — kết nối doanh nghiệp & vận hành)
- `kafka.Config`: `TLS` (*tls.Config) và `SASL` (sasl.Mechanism) cho cả reader lẫn writer; `NewSASLMechanism` hỗ trợ PLAIN, SCRAM-SHA-256, SCRAM-SHA-512; cơ chế khác (vd AWS MSK IAM) gán thẳng vào `Config.SASL` qua option của `kafka.Module`. `DialTimeout`/`ReadTimeout` giờ thực sự được truyền vào reader/writer. Thêm `BatchTimeout`, `CommitInterval` (0 = commit đồng bộ từng message như trước).
- Config `eventbus.tls.*` (`enabled`, `ca_file`, `cert_file`, `key_file`, `server_name`, `insecure_skip_verify`), `eventbus.sasl.*` (`mechanism`, `username`, `password` hỗ trợ `file:`), `eventbus.dial_timeout`, `eventbus.batch_timeout`, `eventbus.commit_interval`. Mật khẩu SASL được che khi log. Cảnh báo khi dùng SASL PLAIN không có TLS. Cấu hình TLS/SASL sai → fail startup.
- `tlsconfig.ClientConfig`: dựng TLS phía client (CA riêng hoặc CA hệ thống, mTLS, ServerName).
- `kafka.Checker` (health): `kafka.Module` đăng ký checker `eventbus` vào `/readyz` — DOWN khi không dial được broker nào (dùng đúng TLS/SASL nên sai chứng chỉ/mật khẩu cũng lộ ra) hoặc khi một consumer lỗi liên tiếp. **Thay đổi hành vi:** service dùng `foundation.WithEventBus()` giờ not-ready khi Kafka không tới được, giống cách `database`/`cache` đang làm.
- Integration test Kafka (`TEST_KAFKA_BROKERS`): độ trễ publish, panic → DLQ, health checker; CI job `integration` chạy thêm Kafka (`apache/kafka:3.9.0`).

### Changed (CI — golangci-lint v2)
- **CI lint chạy lại được:** golangci-lint v1.61 (build bằng go1.23) từ chối module `go 1.25.0` nên job `lint` fail trên `main` từ `e0b26ca` và không có lần lint nào chạy được. Chuyển `.golangci.yml` sang định dạng v2 (bằng `golangci-lint migrate`, giữ nguyên bộ linter và các loại trừ mặc định), CI dùng `golangci-lint-action@v8` + `v2.13.2` và lint cả file gated `integration`.
- Sửa 56 lỗi tồn đọng lộ ra: nhóm import nội bộ `github.com/aupv9/common-go` tách riêng theo `goimports.local-prefixes` (50 file, chỉ đổi thứ tự import); staticcheck QF1002/QF1008/ST1023; đánh dấu một cảnh báo bodyclose báo nhầm ở `httpclient` circuit breaker. Không đổi hành vi.

### Changed (outbox — tách khỏi PostgreSQL)
- **BREAKING — outbox không còn phụ thuộc DB:** package `transport/eventbus/outbox` chỉ còn `Record`, `Message`, interface `Store`, `Relay` và `Module`; không import pgx. Phần PostgreSQL chuyển sang `transport/eventbus/outbox/postgres`: `Schema`, `Execer`, `Save`, `Store` (`NewStore`, `FOR UPDATE SKIP LOCKED`) và fx `Module`. Đổi DB sau này = viết `outbox.Store` mới, không sửa Relay.
  - *Migration:* `outbox.Save(ctx, tx, rec)` → `postgres.Save(ctx, tx, rec)`; `outbox.Schema` → `postgres.Schema` (DDL không đổi, không cần migration DB); `outbox.NewRelay(pool, pub, log)` → `outbox.NewRelay(postgres.NewStore(pool), pub, log)`. Dùng `outbox.Module` trực tiếp thì thêm `postgres.Module` (cấp `outbox.Store`). `foundation.WithOutbox(...)` giữ nguyên API.
- `outbox`: publish lỗi giữa batch → các message đã publish TRƯỚC đó giờ được đánh dấu (commit) thay vì rollback cả batch, nên ít bị publish lại hơn; message lỗi và phần sau vẫn được thử lại lượt sau.
- `outbox.Module`: OnStop chờ vòng relay dừng hẳn (trong hạn stop context) trước khi pool DB/publisher đóng. `WithInterval(0)`/`WithBatchSize(0)` giữ mặc định thay vì panic (`time.NewTicker(0)`) / xử lý 0 message.

### Added (outbox — test)
- `transport/eventbus/outbox/outboxtest`: `MemoryStore` (Store trong bộ nhớ cho unit test, không cần DB) và `RunStoreContract` — bộ test hợp đồng mà mọi `outbox.Store` phải pass (thứ tự, giới hạn batch, publish-then-mark, dừng ở lỗi đầu tiên, giữ nguyên dữ liệu, không giao trùng khi chạy song song).
- Integration test Postgres chạy contract trong schema tạm (không đụng bảng sẵn có); CI job `integration` chạy thêm `./transport/eventbus/outbox/...`.

### Security (hardening — đợt 7)
- **BREAKING — `/admin/*` deny-by-default** (`transport/httpserver`): nhóm `/admin` (vd `/admin/loglevel`) chỉ được mount khi có `WithAdminGuard(...)` hoặc opt-in tường minh `WithInsecureAdmin()`; mặc định trả 404. Trước đây không có guard thì ai gọi tới cổng HTTP cũng `PUT` đổi được log level.
  - *Migration:* production → `foundation.WithHTTP(httpserver.WithAdminGuard(auth.Middleware(v), auth.RequireScopes("admin")))` (hoặc guard IP allowlist); local/dev → `httpserver.WithInsecureAdmin()`.
- **BREAKING — không tin proxy mặc định** (`transport/httpserver`): gin mặc định tin mọi proxy nên client tự đặt `X-Forwarded-For`/`X-Real-IP` để giả IP, né `RateLimit` theo IP và làm sai `client_ip` trong access log. Giờ `ClientIP()` là địa chỉ TCP thật trừ khi peer thuộc proxy được khai báo qua `WithTrustedProxies(...)` / `server.trusted_proxies` (env CSV `APP_SERVER__TRUSTED_PROXIES="10.0.0.0/8,172.16.0.0/12"`). CIDR sai → fail startup.
  - *Migration:* service đứng sau LB/ingress/mesh PHẢI khai báo CIDR của proxy, nếu không mọi request mang IP của proxy (rate limit theo IP sẽ gom toàn bộ traffic vào một bucket).
- **BREAKING — JWT bắt buộc `exp`** (`auth`): `JWTVerifier`/`JWKSVerifier` từ chối token không có claim `exp` (trước đây token như vậy có hiệu lực vĩnh viễn).
  - *Migration:* nếu IdP thật sự phát token không có `exp`, đặt `JWTConfig.AllowMissingExp` / `JWKSConfig.AllowMissingExp` hoặc `APP_AUTH__ALLOW_MISSING_EXP=true` (không khuyến nghị).
- `auth`: thêm `Leeway` (lệch đồng hồ cho exp/nbf/iat) và `Audiences` (chấp nhận một trong nhiều audience, gộp với `Audience`) cho cả JWT lẫn JWKS; map từ `auth.leeway`, `auth.audiences`.
- `auth.JWKSVerifier`:
  - **Key bị thu hồi hết được tin:** bộ key hết hạn sau `KeyTTL` (mặc định 1h) và được tải lại khi verify. Trước đây chỉ tải lại khi gặp `kid` lạ nên key IdP đã gỡ vẫn được tin mãi.
  - **Chống dồn tải:** nhiều request cùng gặp `kid` lạ chỉ gây một lần gọi JWKS; throttle `RefreshInterval` tính cả lần tải lỗi (trước đây IdP lỗi → mỗi request kid lạ đều gọi endpoint). Tải lỗi → giữ bộ key cũ, log qua `JWKSConfig.Logger` nếu có.
  - Lần tải JWKS tách khỏi việc huỷ của request (`context.WithoutCancel`) + `FetchTimeout` (mặc định 10s); client mặc định có timeout thay cho `http.DefaultClient`; response JWKS giới hạn 1 MiB.
  - Hỗ trợ thêm EC (`ES256/384/512`, P-256/384/521), Ed25519 (`EdDSA`) và RSA-PSS (`PS256/384/512`); giới hạn qua `Algorithms`. `HS*`/`none` bị từ chối lúc khởi tạo.
  - Kiểm `alg` của JWK khớp token; bỏ qua key `use=enc`, RSA < 2048 bit và key hỏng thay vì làm hỏng cả bộ.
- `config`: `SplitList` chuẩn hoá field `[]string` từ env CSV hoặc YAML list; `ServerSection.TrustedProxies`; `AuthSection.Audiences/Leeway/AllowMissingExp`.

### Added (observability — metrics exporter)
- `observability`: **Prometheus metrics exporter** — `Otel.MetricsExporter` (`APP_OTEL__METRICS_EXPORTER`) chọn `otlp` (mặc định, giữ nguyên push tới `Endpoint`) | `prometheus` (expose registry qua `Provider.MetricsHandler()` để Prometheus/VictoriaMetrics **scrape**, KHÔNG push) | `none` (tắt metrics, traces vẫn chạy). `Provider.PrometheusRegisterer()` mở registry để service đăng ký thêm collector (vd metric hand-rolled) vào cùng `/metrics`. Non-breaking (mặc định `otlp`). Deps mới chỉ kéo khi build: `otel/exporters/prometheus`, `prometheus/client_golang`.

### Changed (open source — đợt 6)
- **BREAKING — đổi module path:** module path cũ (private) → `github.com/aupv9/common-go`. Service consumer cập nhật import + `go.mod`; không còn cần `GOPRIVATE`.
- **License:** thêm `LICENSE` (MIT) — thư viện trở thành mã nguồn mở.
- **CLI:** thêm `cmd/common-go` — `common-go new <name>` scaffold service chạy được (flags `--postgres --cache --grpc --eventbus --module --dir`). Chỉ dùng stdlib, không thêm dependency.
- **CI:** chuyển từ `.gitlab-ci.yml` sang `.github/workflows/ci.yml` (GitHub Actions: lint + test race/cover + integration pg/redis).

### Fixed / Added (production hardening — đợt 5)
- **Fixed:** lỗi bind cổng lúc khởi động không còn bị nuốt — `httpserver`/`grpcserver` tách `Listen()` (đồng bộ, bind) khỏi `Serve()`; `fx` OnStart bind đồng bộ nên cổng bận → fail startup ngay.
- `database`/`cache`/`observability`: khởi tạo lúc start dùng context có timeout tường minh (thay `context.Background()` trần).
- `transport/httpserver`: `WithAdminGuard` — bảo vệ nhóm `/admin` (vd `/admin/loglevel`) bằng middleware (auth/IP allowlist).
- **Eventbus async retry-topic:** `AsyncRetry` + `RetrySuffix` — đẩy message lỗi sang `<topic>.retry` (header `x-retry-count`) thay vì sleep chặn partition; vượt `RetryMax` → DLQ.
- **Outbox pattern:** package `transport/eventbus/outbox` — `Save` (ghi trong transaction nghiệp vụ) + `Relay` (FOR UPDATE SKIP LOCKED, publish-then-mark, at-least-once); `foundation.WithOutbox`.
- **CI:** `.github/workflows/ci.yml` (lint + `go test -race -cover` + job integration pg/redis).
- **Tests:** nâng coverage tầng transport ≥70% (httpserver 74%, middleware 88%, grpcserver 71%); test xác minh bind-fail.
- **Docs:** đồng bộ yêu cầu Go **1.25+** (ràng buộc bởi OTel SDK v1.44).

### Added (reliability — đợt 4)
- `observability`: cấu hình OTLP đầy đủ — `otel.headers` (vd Authorization cho backend SaaS) và `otel.metric_interval` (chu kỳ export metric), wire vào cả trace lẫn metric exporter (grpc/http).
- `transport/eventbus/driver/kafka`: `Concurrency` — N reader song song mỗi `Subscribe` (Kafka chia partition → tăng throughput, giữ thứ tự trong từng partition). Map từ `eventbus.concurrency`.
- `auth`: `JWKSVerifier` — xác thực JWT RSA bằng key lấy từ JWKS endpoint (OIDC), chọn key theo `kid`, tự refresh khi gặp kid lạ (có throttle `RefreshInterval`) → hỗ trợ xoay key.
- Integration tests gated `//go:build integration` cho `database` (Postgres) và `cache` (Redis/lock/rate-limit) — dùng `TEST_POSTGRES_DSN`/`TEST_REDIS_ADDR`, tự skip nếu chưa set (không thêm dependency).

### Added (scale & ergonomics — đợt 3)
- `observability`: helper app-metrics — `Meter`, `Int64Counter`/`MustInt64Counter`, `Float64Histogram`/`MustFloat64Histogram`, `Int64UpDownCounter` (dùng global MeterProvider, no-op khi tắt).
- `transport/httpserver`: `BindJSON[T]` + `Validate` — bind JSON và validate (`go-playground/validator`), lỗi trả `AppError{Invalid}` kèm map field→tag.
- `cache`: distributed lock nâng cấp — `Lock.Token()`/`Key()` (fencing token), `Lock.Refresh` (gia hạn TTL atomic theo token), `Lock.Watchdog` (tự gia hạn định kỳ); thêm `ErrLockLost`.
- `cache`: `RedisLimiter` — rate limit token-bucket phân tán (Lua + Redis `TIME`), dùng chung quota xuyên replica.
- `transport/httpserver/middleware`: `RateLimit` nhận `Limiter` interface (cắm backend phân tán) + `FailClosed` (mặc định fail-open khi backend lỗi).

### Added (security hardening — đợt 2)
- `tlsconfig`: package lá dựng `*tls.Config` từ file, hỗ trợ TLS và mTLS (`RequireAndVerifyClientCert`), MinVersion TLS 1.2.
- `transport/httpserver`: `WithTLS` + `Server.Start` dùng `ListenAndServeTLS` khi bật; map từ `server.tls.*`.
- `transport/grpcserver`: `WithTLS` (qua `grpc.Creds`); map từ `grpc.tls.*`.
- `config`: `ResolveSecret`/`ResolveSecretOr` — quy ước `file:/path` nạp secret từ file (Docker/K8s secret), áp dụng cho DB/cache/auth.
- `config`: `DatabaseSection`/`AuthSection`/`CacheSection` implement `slog.LogValuer` — che password/secret/DSN khi log.
- `transport/httpserver/middleware`: `AccessLog` redact giá trị query param nhạy cảm (token/password/api_key/...).
- `client/httpclient`: `WithPerAttemptTimeout` — timeout mỗi lần thử (chuyển quyền huỷ sang lúc đóng body của response cuối).
- `config`: thêm `TLSSection` (trong `server.tls` và `grpc.tls`).

### Fixed (correctness hardening — đợt 1)
- `client/httpclient`: `retryTransport` không còn sửa request của caller (tuân thủ hợp đồng `http.RoundTripper`) — clone request rồi mới buffer/replay body.
- `client/httpclient`: thêm "equal jitter" cho exponential backoff (chống thundering herd); `Retry-After` của server vẫn được tôn trọng nguyên giá trị.
- `logger`: `RegisterContextExtractor`/đọc extractor chuyển sang `atomic.Pointer` (copy-on-write) — an toàn goroutine, hết data race tiềm ẩn ở hot path log.
- `response`: hook `SetMetaFunc` lưu qua `atomic.Pointer` — đọc/ghi an toàn goroutine.
- `transport/httpserver/middleware`: janitor của `RateLimit` dừng theo `RateLimitConfig.Context` (gắn lifecycle, hết rò goroutine khi tạo lặp lại).
- `health`: readiness chạy các checker SONG SONG (tổng latency = checker chậm nhất thay vì tổng).

### Added (M6 — Enterprise hardening)
- `auth`: xác thực JWT (HMAC/RSA) độc lập transport — `Verifier`, `Principal` (subject/issuer/scopes/claims), HTTP middleware `Middleware`/`RequireScopes`, gRPC `UnaryInterceptor`/`StreamInterceptor`/`CheckScopes`. fx `Module` cấp `Verifier`.
- `cache`: client Redis (`go-redis`, standalone/cluster) — pool tuning, `redisotel` tracing/metrics, health checker, distributed lock (`AcquireLock`/`Release`, SET NX + Lua release). fx `Module`.
- `transport/httpserver/middleware`: `SecurityHeaders`, `BodyLimit`, `RateLimit` (token-bucket per-key, 429), tích hợp `Gzip` (`gin-contrib/gzip`) — bật qua option `WithSecurityHeaders`/`WithBodyLimit`/`WithRateLimit`/`WithGzip`.
- `client/httpclient`: circuit breaker (`sony/gobreaker`) — `WithCircuitBreaker`; mở mạch sau N lỗi transport liên tiếp, bao ngoài retry.
- `logger`: dynamic log level lúc runtime — `LevelControl` (slog.LevelVar) + handler `GET/PUT /admin/loglevel` (httpserver tự mount).
- `config`: thêm `AuthSection`, `CacheSection`.
- `foundation`: thêm `WithAuth()`, `WithCache()`.

### Added (M5 — gRPC + Event)
- `transport/grpcserver`: gRPC server (grpc-go) với chuỗi interceptor chuẩn (context+request id → recovery → logging → error mapping) cho cả unary lẫn stream, OTel tracing (`otelgrpc`) tuỳ chọn, health service `grpc.health.v1`, reflection (non-prod) và graceful shutdown. Functional options + fx `Module`. Map `errors.Kind` → gRPC `codes` đặt tại transport (giữ `errors` là package lá).
- `transport/eventbus`: abstraction độc lập driver — `Message`, `Handler`, `Publisher`, `Subscriber` + propagate trace context qua message header (`InjectTrace`/`ExtractTrace`).
- `transport/eventbus/driver/kafka`: driver Kafka (`segmentio/kafka-go`) — Publisher (balancer hash theo key, RequireAll, producer span), Subscriber (consumer group, **at-least-once** commit thủ công, retry + backoff, **DLQ** khi hết retry, consumer span). fx `Module`.
- `config`: thêm `GRPCSection` và `EventBusSection`.
- `foundation`: thêm `WithGRPC()` và `WithEventBus()`.

### Added (M4 — Database)
- `database`: pool Postgres `pgxpool` production-ready — tuning (max/min conns, lifetimes, connect timeout), ping fail-fast lúc khởi động, tracing query qua `otelpgx` (bật khi OTel on), DSN builder từ field rời hoặc DSN trực tiếp. fx `Module` đóng pool qua lifecycle.
- `database`: `Migrate` (golang-migrate, driver pgx5 + source file), tuỳ chọn chạy "up" lúc khởi động (`migrate_on_start`), idempotent với `ErrNoChange`.
- `database`: `Checker` (health.Checker) tự đăng ký vào readiness.
- `config`: thêm `DatabaseSection`.
- `foundation`: thêm `WithPostgres()`.

### Added (M3 — Observability)
- `observability`: OpenTelemetry — TracerProvider (batch + OTLP gRPC/HTTP, sampler ParentBased ratio), MeterProvider (periodic OTLP) + runtime metrics, propagator W3C TraceContext+Baggage. No-op khi tắt (không cần collector cho local). Shutdown/flush qua `fx.Lifecycle`. `SpanLogAttrs` bơm trace_id/span_id.
- `logger`: `RegisterContextExtractor` — bơm field từ context (vd OTel) vào log mà không tạo phụ thuộc ngược.
- `config`: thêm `OtelSection` (enabled/endpoint/protocol/insecure/sample_ratio/version).
- `transport/httpserver`: tự gắn `otelgin` khi bật OTel; `response` meta lấy trace_id từ span context.
- `client/httpclient`: bọc `otelhttp` mặc định (propagation + client span); `WithoutOTel` để tắt.
- `foundation`: `Core()` thêm `observability.Module`.

### Added (M2 — HTTP)
- `transport/httpserver`: HTTP server trên `gin` với bộ middleware chuẩn (ContextLogger → RequestID → Recovery → AccessLog → Timeout → CORS), graceful shutdown qua `fx.Lifecycle`, tự gắn health endpoint và cấu hình `response` meta (request_id/trace_id). Functional options + fx `Module`.
- `transport/httpserver/middleware`: `RequestID` (sinh/propagate `X-Request-ID`), `Recovery` (panic → 500, không lộ stack), `AccessLog` (structured, skip health), `Timeout`, `CORS`.
- `client/httpclient`: factory `*http.Client` production-ready — pool tuning, timeout, retry (exponential backoff + Retry-After, chỉ method idempotent mặc định), điểm cắm OTel (`WithBaseTransport`). Functional options + fx `Module`.
- `foundation`: thêm `WithHTTP()` và `WithHTTPClient()`.
- `logger`: thêm `RequestIDFromContext` / `TraceIDFromContext`.
- `examples/minimal-service`: rút gọn về `foundation.Core()` + `foundation.WithHTTP()` (main ~20 dòng).

### Added (M1 — Skeleton)
- `errors`: error model `AppError` (Code/Message/HTTP/GRPC/Cause/Metadata) + constructor (NotFound, Invalid, Internal, Unauthorized, Forbidden, Conflict, Unavailable). Tương thích `errors.Is/As/Unwrap`.
- `response`: response envelope chuẩn (`{data,error,meta}`) + helper `OK`/`Created`/`Error`/`List`; tự map `AppError` → HTTP status.
- `config`: `Load[T]` (defaults → YAML → env) với `koanf` + validate bằng `go-playground/validator`; struct nền `AppConfig`; fx `Module`.
- `logger`: `log/slog` (JSON/text) + truyền `service`/`request_id`/`trace_id` qua context; fx `Module`.
- `health`: `/healthz` `/readyz` `/info`, `Checker` registry, build info qua `-ldflags`; fx `Module`.
- `foundation`: `Core()` gom config + logger + health, route log của fx qua slog.
- `examples/minimal-service`: service mẫu (gin) chạy được.

[Unreleased]: https://github.com/aupv9/common-go/commits/main
