package logger

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

type Format string

const (
	FormatJSON Format = "json"
	FormatText Format = "text"
)

type Config struct {
	Level   string
	Format  Format
	Service string
	Writer  io.Writer
}

func New(cfg Config) *slog.Logger {
	l, _ := NewWithControl(cfg)
	return l
}

func NewWithControl(cfg Config) (*slog.Logger, *LevelControl) {
	w := cfg.Writer
	if w == nil {
		w = os.Stdout
	}

	lvar := new(slog.LevelVar)
	lvar.Set(parseLevel(cfg.Level))
	opts := &slog.HandlerOptions{Level: lvar}

	var base slog.Handler
	switch Format(strings.ToLower(string(cfg.Format))) {
	case FormatText:
		base = slog.NewTextHandler(w, opts)
	default:
		base = slog.NewJSONHandler(w, opts)
	}

	h := &contextHandler{Handler: base}
	l := slog.New(h)
	if cfg.Service != "" {
		l = l.With(slog.String("service", cfg.Service))
	}
	return l, &LevelControl{v: lvar}
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
