package observability

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

func Meter(name string) metric.Meter { return otel.Meter(name) }

func Int64Counter(m metric.Meter, name, desc, unit string) (metric.Int64Counter, error) {
	return m.Int64Counter(name, metric.WithDescription(desc), metric.WithUnit(unit))
}

func MustInt64Counter(m metric.Meter, name, desc, unit string) metric.Int64Counter {
	c, err := Int64Counter(m, name, desc, unit)
	if err != nil {
		panic("observability: create counter " + name + ": " + err.Error())
	}
	return c
}

func Float64Histogram(m metric.Meter, name, desc, unit string) (metric.Float64Histogram, error) {
	return m.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit(unit))
}

func MustFloat64Histogram(m metric.Meter, name, desc, unit string) metric.Float64Histogram {
	h, err := Float64Histogram(m, name, desc, unit)
	if err != nil {
		panic("observability: create histogram " + name + ": " + err.Error())
	}
	return h
}

func Int64UpDownCounter(m metric.Meter, name, desc, unit string) (metric.Int64UpDownCounter, error) {
	return m.Int64UpDownCounter(name, metric.WithDescription(desc), metric.WithUnit(unit))
}
