package config

import "time"

type options struct {
	filePath     string
	fileOptional bool
	envPrefix    string
	delim        string
	structTag    string
	defaults     any
}

func defaultOptions() options {
	return options{
		filePath:     "",
		fileOptional: true,
		envPrefix:    "APP_",
		delim:        ".",
		structTag:    "koanf",
		defaults:     DefaultAppConfig(),
	}
}

type Option func(*options)

func WithFile(path string) Option {
	return func(o *options) { o.filePath = path; o.fileOptional = false }
}

func WithOptionalFile(path string) Option {
	return func(o *options) { o.filePath = path; o.fileOptional = true }
}

func WithEnvPrefix(prefix string) Option {
	return func(o *options) { o.envPrefix = prefix }
}

func WithDefaults(v any) Option {
	return func(o *options) { o.defaults = v }
}

func WithStructTag(tag string) Option {
	return func(o *options) { o.structTag = tag }
}

type AppConfig struct {
	App      AppSection      `koanf:"app"`
	Log      LogSection      `koanf:"log"`
	Server   ServerSection   `koanf:"server"`
	GRPC     GRPCSection     `koanf:"grpc"`
	Otel     OtelSection     `koanf:"otel"`
	Database DatabaseSection `koanf:"database"`
	EventBus EventBusSection `koanf:"eventbus"`
	Auth     AuthSection     `koanf:"auth"`
	Cache    CacheSection    `koanf:"cache"`
	Health   HealthSection   `koanf:"health"`
}

type AppSection struct {
	Name string `koanf:"name" validate:"required"`
	Env  string `koanf:"env" validate:"required,oneof=local dev staging prod"`
}

type LogSection struct {
	Level  string `koanf:"level" validate:"required,oneof=debug info warn error"`
	Format string `koanf:"format" validate:"required,oneof=json text"`
}

type ServerSection struct {
	Host            string        `koanf:"host"`
	Port            int           `koanf:"port" validate:"required,min=1,max=65535"`
	ReadTimeout     time.Duration `koanf:"read_timeout"`
	WriteTimeout    time.Duration `koanf:"write_timeout"`
	ShutdownTimeout time.Duration `koanf:"shutdown_timeout"`
	TLS             TLSSection    `koanf:"tls"`
	TrustedProxies  []string      `koanf:"trusted_proxies"`
}

type HealthSection struct {
	DrainDelay time.Duration `koanf:"drain_delay"`
}

type TLSSection struct {
	Enabled      bool   `koanf:"enabled"`
	CertFile     string `koanf:"cert_file"`
	KeyFile      string `koanf:"key_file"`
	ClientCAFile string `koanf:"client_ca_file"`
}

type GRPCSection struct {
	Host            string        `koanf:"host"`
	Port            int           `koanf:"port" validate:"min=0,max=65535"`
	Reflection      bool          `koanf:"reflection"`
	ShutdownTimeout time.Duration `koanf:"shutdown_timeout"`
	MaxRecvMsgSize  int           `koanf:"max_recv_msg_size"`
	MaxSendMsgSize  int           `koanf:"max_send_msg_size"`
	TLS             TLSSection    `koanf:"tls"`
}

type OtelSection struct {
	Enabled         bool              `koanf:"enabled"`
	Endpoint        string            `koanf:"endpoint"`
	Protocol        string            `koanf:"protocol" validate:"oneof=grpc http"`
	Insecure        bool              `koanf:"insecure"`
	SampleRatio     float64           `koanf:"sample_ratio" validate:"min=0,max=1"`
	Version         string            `koanf:"version"`
	Headers         map[string]string `koanf:"headers"`
	MetricInterval  time.Duration     `koanf:"metric_interval"`
	MetricsExporter string            `koanf:"metrics_exporter" validate:"omitempty,oneof=otlp prometheus none"`
}

type DatabaseSection struct {
	DSN             string        `koanf:"dsn"`
	Host            string        `koanf:"host"`
	Port            int           `koanf:"port"`
	User            string        `koanf:"user"`
	Password        string        `koanf:"password"`
	Name            string        `koanf:"name"`
	SSLMode         string        `koanf:"ssl_mode"`
	MaxConns        int32         `koanf:"max_conns"`
	MinConns        int32         `koanf:"min_conns"`
	MaxConnLifetime time.Duration `koanf:"max_conn_lifetime"`
	MaxConnIdleTime time.Duration `koanf:"max_conn_idle_time"`
	ConnectTimeout  time.Duration `koanf:"connect_timeout"`
	MigrateOnStart  bool          `koanf:"migrate_on_start"`
	MigrationsPath  string        `koanf:"migrations_path"`
}

type EventBusSection struct {
	Brokers      []string      `koanf:"brokers"`
	GroupID      string        `koanf:"group_id"`
	RetryMax     int           `koanf:"retry_max"`
	RetryBackoff time.Duration `koanf:"retry_backoff"`
	DLQEnabled   bool          `koanf:"dlq_enabled"`
	DLQSuffix    string        `koanf:"dlq_suffix"`
	Concurrency  int           `koanf:"concurrency"`
	AsyncRetry   bool          `koanf:"async_retry"`
	RetrySuffix  string        `koanf:"retry_suffix"`

	AsyncRetryDelay time.Duration `koanf:"async_retry_delay"`

	DialTimeout    time.Duration    `koanf:"dial_timeout"`
	BatchTimeout   time.Duration    `koanf:"batch_timeout"`
	CommitInterval time.Duration    `koanf:"commit_interval"`
	TLS            ClientTLSSection `koanf:"tls"`
	SASL           SASLSection      `koanf:"sasl"`
}

type ClientTLSSection struct {
	Enabled            bool   `koanf:"enabled"`
	CAFile             string `koanf:"ca_file"`
	CertFile           string `koanf:"cert_file"`
	KeyFile            string `koanf:"key_file"`
	ServerName         string `koanf:"server_name"`
	InsecureSkipVerify bool   `koanf:"insecure_skip_verify"`
}

type SASLSection struct {
	Mechanism string `koanf:"mechanism"`
	Username  string `koanf:"username"`
	Password  string `koanf:"password"`
}

type AuthSection struct {
	Algorithm       string        `koanf:"algorithm"`
	Secret          string        `koanf:"secret"`
	PublicKeyPEM    string        `koanf:"public_key_pem"`
	Issuer          string        `koanf:"issuer"`
	Audience        string        `koanf:"audience"`
	Audiences       []string      `koanf:"audiences"`
	ScopeClaim      string        `koanf:"scope_claim"`
	Leeway          time.Duration `koanf:"leeway"`
	AllowMissingExp bool          `koanf:"allow_missing_exp"`
}

type CacheSection struct {
	Addrs            []string         `koanf:"addrs"`
	ClusterMode      bool             `koanf:"cluster_mode"`
	Username         string           `koanf:"username"`
	Password         string           `koanf:"password"`
	DB               int              `koanf:"db"`
	MasterName       string           `koanf:"master_name"`
	SentinelUsername string           `koanf:"sentinel_username"`
	SentinelPassword string           `koanf:"sentinel_password"`
	TLS              ClientTLSSection `koanf:"tls"`

	PoolSize     int           `koanf:"pool_size"`
	MinIdleConns int           `koanf:"min_idle_conns"`
	DialTimeout  time.Duration `koanf:"dial_timeout"`
	ReadTimeout  time.Duration `koanf:"read_timeout"`
	WriteTimeout time.Duration `koanf:"write_timeout"`
}

func DefaultAppConfig() *AppConfig {
	return &AppConfig{
		App: AppSection{
			Name: "service",
			Env:  "local",
		},
		Log: LogSection{
			Level:  "info",
			Format: "json",
		},
		Server: ServerSection{
			Host:            "0.0.0.0",
			Port:            8080,
			ReadTimeout:     15 * time.Second,
			WriteTimeout:    15 * time.Second,
			ShutdownTimeout: 10 * time.Second,
		},
		GRPC: GRPCSection{
			Host:            "0.0.0.0",
			Port:            9090,
			Reflection:      true,
			ShutdownTimeout: 10 * time.Second,
		},
		Otel: OtelSection{
			Enabled:         false,
			Endpoint:        "localhost:4317",
			Protocol:        "grpc",
			Insecure:        true,
			SampleRatio:     1.0,
			MetricsExporter: "otlp",
		},
		Database: DatabaseSection{
			Host:            "localhost",
			Port:            5432,
			SSLMode:         "disable",
			MaxConns:        10,
			MinConns:        2,
			MaxConnLifetime: time.Hour,
			MaxConnIdleTime: 30 * time.Minute,
			ConnectTimeout:  5 * time.Second,
			MigrationsPath:  "migrations",
		},
		EventBus: EventBusSection{
			Brokers:      []string{"localhost:9092"},
			RetryMax:     3,
			RetryBackoff: 200 * time.Millisecond,
			DLQEnabled:   true,
			DLQSuffix:    ".DLQ",
		},
		Auth: AuthSection{
			Algorithm:  "HS256",
			ScopeClaim: "scope",
		},
		Cache: CacheSection{
			Addrs:        []string{"localhost:6379"},
			PoolSize:     10,
			MinIdleConns: 2,
			DialTimeout:  5 * time.Second,
			ReadTimeout:  3 * time.Second,
			WriteTimeout: 3 * time.Second,
		},
	}
}
