module github.com/palemoky/oppenheimer/services/recon

go 1.27

require (
	github.com/go-sql-driver/mysql v1.10.1
	github.com/palemoky/oppenheimer/api v0.0.0
	github.com/palemoky/oppenheimer/pkg v0.0.0
	github.com/palemoky/oppenheimer/services/coupon v0.0.0-00010101000000-000000000000
	github.com/palemoky/oppenheimer/services/inventory v0.0.0
	github.com/palemoky/oppenheimer/services/location v0.0.0
	github.com/palemoky/oppenheimer/services/order v0.0.0
	github.com/palemoky/oppenheimer/services/orderindex v0.0.0
	github.com/palemoky/oppenheimer/services/payment v0.0.0
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/metric v1.48.0
	go.opentelemetry.io/otel/sdk/metric v1.48.0
	google.golang.org/protobuf v1.36.12
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/XSAM/otelsql v0.44.0 // indirect
	github.com/cenkalti/backoff/v5 v5.0.3 // indirect
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/mfridman/interpolate v0.0.2 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	github.com/pressly/goose/v3 v3.30.0 // indirect
	github.com/sethvargo/go-retry v0.5.0 // indirect
	github.com/twmb/franz-go v1.22.3 // indirect
	github.com/twmb/franz-go/pkg/kadm v1.20.0 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.1 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.72.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/runtime v0.72.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc v1.47.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/grpc v1.85.0 // indirect
)

replace (
	github.com/palemoky/oppenheimer/api => ../../api
	github.com/palemoky/oppenheimer/pkg => ../../pkg
	github.com/palemoky/oppenheimer/services/inventory => ../inventory
	github.com/palemoky/oppenheimer/services/order => ../order
	github.com/palemoky/oppenheimer/services/orderindex => ../orderindex
	github.com/palemoky/oppenheimer/services/payment => ../payment
)

replace github.com/palemoky/oppenheimer/services/location => ../location

replace github.com/palemoky/oppenheimer/services/coupon => ../coupon
