// Command queue runs queue-svc: the waiting room and admission control.
//
// Ports: HTTP_ADDR serves the public API (joining the queue, positions);
// ADMIN_ADDR (internal only) serves /metrics, /livez, /readyz, /buildz,
// /debug/pprof and operator endpoints. Background work: the T0 opener and
// the admission controllers (one per event, leader-elected in PostgreSQL),
// which read inventory-svc's units left over gRPC.
package main

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/Sanjay-Mx21/holdfast/internal/inventory"
	"github.com/Sanjay-Mx21/holdfast/internal/payment"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/app"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/authn"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/buildinfo"
	cfgpkg "github.com/Sanjay-Mx21/holdfast/internal/platform/config"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/grpcx"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/health"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/httpx"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/logging"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/metrics"
	hfotel "github.com/Sanjay-Mx21/holdfast/internal/platform/otel"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/postgres"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/ratelimit"
	"github.com/Sanjay-Mx21/holdfast/internal/platform/valkey"
	"github.com/Sanjay-Mx21/holdfast/internal/pow"
	"github.com/Sanjay-Mx21/holdfast/internal/queue"
)

const serviceName = "queue"

type config struct {
	Service  cfgpkg.Service
	HTTP     cfgpkg.HTTP
	Valkey   cfgpkg.Valkey
	Postgres cfgpkg.Postgres

	AdminToken string `env:"ADMIN_TOKEN,required,unset"`

	// AccessJWKSURL is auth-svc's key set: buyers are identified by its access
	// tokens (Authorization: Bearer). Required unless DEV_IDENTITY is on.
	AccessJWKSURL string `env:"ACCESS_JWKS_URL"`
	// DevIdentity also accepts the X-Dev-User-Id header on requests that carry
	// no token, for development and load tests (E2 simulates 50,000 buyers
	// with it). Only in development and test (P71).
	DevIdentity bool `env:"DEV_IDENTITY" envDefault:"false"`

	JoinIPBurst       int     `env:"JOIN_IP_BURST" envDefault:"30"`
	JoinIPPerSecond   float64 `env:"JOIN_IP_PER_SECOND" envDefault:"10"`
	JoinUserBurst     int     `env:"JOIN_USER_BURST" envDefault:"5"`
	JoinUserPerSecond float64 `env:"JOIN_USER_PER_SECOND" envDefault:"1"`

	PositionUserBurst     int     `env:"POSITION_USER_BURST" envDefault:"10"`
	PositionUserPerSecond float64 `env:"POSITION_USER_PER_SECOND" envDefault:"1"`
	AdmitUserBurst        int     `env:"ADMIT_USER_BURST" envDefault:"5"`
	AdmitUserPerSecond    float64 `env:"ADMIT_USER_PER_SECOND" envDefault:"1"`

	// Admission tokens: signed with the private key; the JWKS publishes its
	// public key plus any extra public keys (the old key during a rotation).
	AdmissionPrivateKeyFile      string        `env:"ADMISSION_PRIVATE_KEY_FILE,required"`
	AdmissionExtraPublicKeyFiles []string      `env:"ADMISSION_EXTRA_PUBLIC_KEY_FILES" envSeparator:","`
	AdmissionTokenTTL            time.Duration `env:"ADMISSION_TOKEN_TTL" envDefault:"10m"`

	// TrustedProxies are the addresses (CIDRs) of the edge: only requests
	// from them have their X-Forwarded-For believed for per-IP limits.
	TrustedProxies []string `env:"TRUSTED_PROXIES" envSeparator:","`

	// OpenCheckInterval is how often the opener looks for queues due to open
	// at T0. Joins open a due queue themselves, so this only bounds how long
	// the state can read PRE after T0 when nobody joins.
	OpenCheckInterval time.Duration `env:"OPEN_CHECK_INTERVAL" envDefault:"250ms"`

	// Admission control: the leader of each event admits every
	// ADMISSION_TICK; standbys retry leadership every LEADER_RETRY_INTERVAL;
	// new events are picked up every ADMISSION_RESCAN_INTERVAL.
	AdmissionTick           time.Duration `env:"ADMISSION_TICK" envDefault:"250ms"`
	LeaderRetryInterval     time.Duration `env:"LEADER_RETRY_INTERVAL" envDefault:"2s"`
	AdmissionRescanInterval time.Duration `env:"ADMISSION_RESCAN_INTERVAL" envDefault:"2s"`

	// inventory-svc's internal gRPC API: each admission leader reads the
	// units left every tick, keeps open sessions within the units left times
	// OVERSUBSCRIPTION_FACTOR, and marks a sold-out queue SOLD_OUT. Empty:
	// neither happens. SERVICE_PRIVATE_KEY_FILE signs queue-svc's service
	// tokens (inventory trusts the matching public key).
	InventoryGRPCAddr     string  `env:"INVENTORY_GRPC_ADDR"`
	ServicePrivateKeyFile string  `env:"SERVICE_PRIVATE_KEY_FILE"`
	OversubscriptionRatio float64 `env:"OVERSUBSCRIPTION_FACTOR" envDefault:"1.3"`

	// Adaptive admission (task 5.4): with PAYMENT_GRPC_ADDR set, each
	// leader's rate follows the payment provider's pressure, read from
	// payment-svc every PRESSURE_INTERVAL. It halves (at most once per
	// AIMD_COOLDOWN, never below AIMD_FLOOR of the event's rate) when the
	// provider's p99 exceeds AIMD_LATENCY_SLO or more than AIMD_MAX_ERROR_RATIO
	// of its calls fail (judged from AIMD_MIN_CALLS calls), pauses while the
	// provider's circuit breaker is open, and otherwise climbs by AIMD_STEP of
	// the event's rate per second, never above it. Empty: leaders admit at
	// the event's rate. Needs SERVICE_PRIVATE_KEY_FILE.
	PaymentGRPCAddr   string        `env:"PAYMENT_GRPC_ADDR"`
	PressureInterval  time.Duration `env:"PRESSURE_INTERVAL" envDefault:"1s"`
	AIMDLatencySLO    time.Duration `env:"AIMD_LATENCY_SLO" envDefault:"2s"`
	AIMDMaxErrorRatio float64       `env:"AIMD_MAX_ERROR_RATIO" envDefault:"0.01"`
	AIMDMinCalls      int64         `env:"AIMD_MIN_CALLS" envDefault:"20"`
	AIMDCooldown      time.Duration `env:"AIMD_COOLDOWN" envDefault:"5s"`
	AIMDStep          float64       `env:"AIMD_STEP" envDefault:"0.05"`
	AIMDFloor         float64       `env:"AIMD_FLOOR" envDefault:"0.05"`

	// Proof of work at join (internal/pow): challenges of POW_DIFFICULTY
	// bits, one bit more per doubling of the challenge rate above
	// POW_SURGE_RATE per second (per replica), up to POW_MAX_DIFFICULTY. 0
	// turns it off, for development and load tests; only in development and test.
	// POW_SECRET signs challenges and must be the same on every replica.
	PoWDifficulty    int           `env:"POW_DIFFICULTY" envDefault:"18"`
	PoWMaxDifficulty int           `env:"POW_MAX_DIFFICULTY" envDefault:"22"`
	PoWSurgeRate     float64       `env:"POW_SURGE_RATE" envDefault:"200"`
	PoWChallengeTTL  time.Duration `env:"POW_CHALLENGE_TTL" envDefault:"2m"`
	PoWSecret        string        `env:"POW_SECRET,unset"`
}

func (c *config) trustedProxies() ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, s := range c.TrustedProxies {
		p, err := netip.ParsePrefix(strings.TrimSpace(s))
		if err != nil {
			return nil, fmt.Errorf("TRUSTED_PROXIES: %q is not a CIDR such as 10.250.0.10/32", s)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

func (c *config) limits() queue.Limits {
	return queue.Limits{
		JoinPerIP:       ratelimit.Rule{Capacity: c.JoinIPBurst, Rate: c.JoinIPPerSecond},
		JoinPerUser:     ratelimit.Rule{Capacity: c.JoinUserBurst, Rate: c.JoinUserPerSecond},
		PositionPerUser: ratelimit.Rule{Capacity: c.PositionUserBurst, Rate: c.PositionUserPerSecond},
		AdmitPerUser:    ratelimit.Rule{Capacity: c.AdmitUserBurst, Rate: c.AdmitUserPerSecond},
	}
}

func (c *config) Validate() error {
	errs := []error{cfgpkg.ValidateAll(c.Service, c.HTTP, c.Valkey, c.Postgres)}
	if err := c.Service.CheckSecret("ADMIN_TOKEN", c.AdminToken); err != nil {
		errs = append(errs, err)
	}
	if _, err := c.trustedProxies(); err != nil {
		errs = append(errs, err)
	}
	if c.OpenCheckInterval < 10*time.Millisecond || c.OpenCheckInterval > 10*time.Second {
		errs = append(errs, errors.New("OPEN_CHECK_INTERVAL must be between 10ms and 10s"))
	}
	if c.AdmissionTick < 10*time.Millisecond || c.AdmissionTick > 10*time.Second {
		errs = append(errs, errors.New("ADMISSION_TICK must be between 10ms and 10s"))
	}
	if c.LeaderRetryInterval < 100*time.Millisecond || c.LeaderRetryInterval > time.Minute {
		errs = append(errs, errors.New("LEADER_RETRY_INTERVAL must be between 100ms and 1m"))
	}
	if c.AdmissionRescanInterval < 100*time.Millisecond || c.AdmissionRescanInterval > time.Minute {
		errs = append(errs, errors.New("ADMISSION_RESCAN_INTERVAL must be between 100ms and 1m"))
	}
	if c.DevIdentity && !c.Service.AllowsDevSettings() {
		errs = append(errs, errors.New("DEV_IDENTITY must not be enabled outside development and test: anyone could claim any user ID"))
	}
	if c.AccessJWKSURL == "" && !c.DevIdentity {
		errs = append(errs, errors.New("set ACCESS_JWKS_URL (auth-svc's key set) so buyers can sign in"))
	}
	if c.AccessJWKSURL != "" {
		if u, err := url.Parse(c.AccessJWKSURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, errors.New("ACCESS_JWKS_URL must be an http(s) URL"))
		}
	}
	l := c.limits()
	if err := l.JoinPerIP.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("JOIN_IP_BURST / JOIN_IP_PER_SECOND: %w", err))
	}
	if err := l.JoinPerUser.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("JOIN_USER_BURST / JOIN_USER_PER_SECOND: %w", err))
	}
	if err := l.PositionPerUser.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("POSITION_USER_BURST / POSITION_USER_PER_SECOND: %w", err))
	}
	if err := l.AdmitPerUser.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("ADMIT_USER_BURST / ADMIT_USER_PER_SECOND: %w", err))
	}
	if c.AdmissionTokenTTL < time.Minute || c.AdmissionTokenTTL > time.Hour {
		errs = append(errs, errors.New("ADMISSION_TOKEN_TTL must be between 1m and 1h"))
	}
	if c.InventoryGRPCAddr != "" && c.ServicePrivateKeyFile == "" {
		errs = append(errs, errors.New("INVENTORY_GRPC_ADDR needs SERVICE_PRIVATE_KEY_FILE: inventory accepts only signed callers"))
	}
	if c.OversubscriptionRatio < 1 || c.OversubscriptionRatio > 10 {
		errs = append(errs, errors.New("OVERSUBSCRIPTION_FACTOR must be between 1 and 10"))
	}
	if c.PaymentGRPCAddr != "" && c.ServicePrivateKeyFile == "" {
		errs = append(errs, errors.New("PAYMENT_GRPC_ADDR needs SERVICE_PRIVATE_KEY_FILE: payment-svc accepts only signed callers"))
	}
	if c.PressureInterval < 100*time.Millisecond || c.PressureInterval > 30*time.Second || c.AIMDCooldown < c.PressureInterval {
		errs = append(errs, errors.New("PRESSURE_INTERVAL must be between 100ms and 30s, and AIMD_COOLDOWN at least as long"))
	}
	if c.AIMDLatencySLO <= 0 || c.AIMDMaxErrorRatio <= 0 || c.AIMDMaxErrorRatio >= 1 || c.AIMDMinCalls < 1 ||
		c.AIMDStep <= 0 || c.AIMDStep > 1 || c.AIMDFloor <= 0 || c.AIMDFloor > 1 {
		errs = append(errs, errors.New("AIMD_LATENCY_SLO and AIMD_MIN_CALLS must be positive, and AIMD_MAX_ERROR_RATIO, AIMD_STEP and AIMD_FLOOR fractions above 0"))
	}
	switch {
	case c.PoWDifficulty == 0 && !c.Service.AllowsDevSettings():
		errs = append(errs, errors.New("POW_DIFFICULTY must not be 0 outside development and test: joins would need no proof of work"))
	case c.PoWDifficulty < 0 || c.PoWDifficulty > c.PoWMaxDifficulty || c.PoWMaxDifficulty > pow.MaxDifficulty:
		errs = append(errs, fmt.Errorf("POW_DIFFICULTY and POW_MAX_DIFFICULTY must satisfy 0 <= difficulty <= max <= %d", pow.MaxDifficulty))
	case c.PoWDifficulty > 0 && c.Service.CheckSecret("POW_SECRET", c.PoWSecret) != nil:
		errs = append(errs, fmt.Errorf("%w (the same on every replica)", c.Service.CheckSecret("POW_SECRET", c.PoWSecret)))
	case c.PoWDifficulty > 0 && c.PoWSurgeRate <= 0:
		errs = append(errs, errors.New("POW_SURGE_RATE must be above 0"))
	case c.PoWDifficulty > 0 && (c.PoWChallengeTTL < 10*time.Second || c.PoWChallengeTTL > 10*time.Minute):
		errs = append(errs, errors.New("POW_CHALLENGE_TTL must be between 10s and 10m"))
	}
	return errors.Join(errs...)
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, serviceName+":", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := cfgpkg.Load[config]()
	if err != nil {
		return err
	}
	log, err := logging.New(os.Stdout, cfg.Service.LogLevel, cfg.Service.LogFormat, serviceName, cfg.Service.Environment)
	if err != nil {
		return err
	}
	slog.SetDefault(log)
	bi := buildinfo.Get()
	log.Info("starting", "commit", bi.Commit, "go_version", bi.GoVersion)

	shutdownTracing, exporting, err := hfotel.Setup(ctx, serviceName, bi.Version, cfg.Service.Environment)
	if err != nil {
		return err
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(sctx) // flush buffered spans
	}()
	log.Info("tracing", "exporting", exporting)

	reg := metrics.NewRegistry(serviceName)

	rdb, err := valkey.New(ctx, cfg.Valkey, serviceName)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()

	// PostgreSQL elects the admission leaders (advisory locks). Readiness does
	// not depend on it: if it is down, admissions pause but joining and
	// positions keep working.
	pool, err := postgres.NewPool(ctx, cfg.Postgres, serviceName)
	if err != nil {
		return err
	}
	defer pool.Close()

	store := queue.NewStore(rdb)
	if err := store.LoadScripts(ctx); err != nil {
		return err
	}
	svc := queue.NewService(store)
	lim := ratelimit.New(rdb)
	if err := lim.Load(ctx); err != nil {
		return err
	}

	// Buyers: auth-svc's access tokens, and the development header if allowed.
	if cfg.DevIdentity {
		log.Warn("DEV_IDENTITY is on: requests without a token may name their buyer in X-Dev-User-Id, which anyone can set")
	}
	identity, accessKeys := authn.NewAccessIdentity(ctx, cfg.AccessJWKSURL, cfg.DevIdentity, 5*time.Second,
		&http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}, reg, log)
	var background []app.Component
	checks := []health.Check{valkey.Check(rdb)}
	if accessKeys != nil {
		checks = append(checks, health.Check{Name: "access-keys", Fn: accessKeys.Check})
		background = append(background, accessKeys)
	}
	hc := health.New(2*time.Second, checks...)
	httpMetrics := httpx.NewHTTPMetrics(reg)
	public := httpx.NewRouter(
		httpx.Trace(), // outermost: the span covers the whole request
		httpx.RequestID(),
		httpx.AccessLog(log, cfg.HTTP.AccessLogSuccess),
		httpMetrics.Middleware(),
		httpx.Recover(),
		httpx.SecurityHeaders(),
		httpx.BodyLimit(cfg.HTTP.MaxBodyBytes),
		httpx.Timeout(cfg.HTTP.RequestTimeout),
	)
	admin := httpx.NewAdminRouter(metrics.Handler(reg), hc)
	raw, err := os.ReadFile(filepath.Clean(cfg.AdmissionPrivateKeyFile))
	if err != nil {
		return fmt.Errorf("read admission private key: %w", err)
	}
	signingKey, err := authn.ParsePrivateKeyPEM(raw)
	if err != nil {
		return err
	}
	published := []ed25519.PublicKey{signingKey.Public().(ed25519.PublicKey)}
	if len(cfg.AdmissionExtraPublicKeyFiles) > 0 {
		extra, err := authn.LoadPublicKeys(cfg.AdmissionExtraPublicKeyFiles)
		if err != nil {
			return err
		}
		for _, k := range extra {
			published = append(published, k)
		}
	}
	log.Info("signing admission tokens", "kid", authn.KeyID(published[0]), "published_keys", len(published))

	qm := queue.NewMetrics(reg)
	trusted, _ := cfg.trustedProxies() // validated at load
	if len(trusted) > 0 {
		log.Info("trusting X-Forwarded-For from the edge", "proxies", cfg.TrustedProxies)
	}
	handler := queue.NewHandler(svc, lim, cfg.limits(), qm, authn.NewIssuer(signingKey, cfg.AdmissionTokenTTL), authn.NewJWKSet(published...)).
		TrustProxies(trusted...)
	if cfg.PoWDifficulty > 0 {
		issuer, err := pow.NewIssuer([]byte(cfg.PoWSecret), cfg.PoWChallengeTTL)
		if err != nil {
			return err
		}
		difficulty, err := pow.NewDifficulty(cfg.PoWDifficulty, cfg.PoWMaxDifficulty, cfg.PoWSurgeRate)
		if err != nil {
			return err
		}
		handler.RequireProofOfWork(&queue.ProofOfWork{Issuer: issuer, Difficulty: difficulty})
		log.Info("joins need proof of work", "difficulty", cfg.PoWDifficulty, "max_difficulty", cfg.PoWMaxDifficulty,
			"surge_rate_per_second", cfg.PoWSurgeRate)
	} else {
		log.Warn("POW_DIFFICULTY is 0: joins need no proof of work")
	}
	handler.Register(public, admin, identity, authn.RequireStaticToken(cfg.AdminToken))

	admission := queue.AdmissionConfig{
		Tick: cfg.AdmissionTick, RetryLeadership: cfg.LeaderRetryInterval, Rescan: cfg.AdmissionRescanInterval,
		Oversubscription: cfg.OversubscriptionRatio,
	}
	var serviceKey ed25519.PrivateKey
	if cfg.ServicePrivateKeyFile != "" {
		raw, err := os.ReadFile(filepath.Clean(cfg.ServicePrivateKeyFile))
		if err != nil {
			return fmt.Errorf("read service key: %w", err)
		}
		if serviceKey, err = authn.ParsePrivateKeyPEM(raw); err != nil {
			return err
		}
	}
	if cfg.InventoryGRPCAddr != "" {
		key := serviceKey
		conn, err := grpcx.Dial(grpcx.ClientConfig{
			Target: cfg.InventoryGRPCAddr, Tokens: authn.NewServiceTokenSource(key, serviceName, "inventory"),
			Timeout: cfg.AdmissionTick,
		})
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		admission.Inventory = inventory.NewClient(conn)
		log.Info("admissions follow inventory's units left", "addr", cfg.InventoryGRPCAddr,
			"oversubscription_factor", cfg.OversubscriptionRatio, "kid", authn.KeyID(key.Public().(ed25519.PublicKey)))
	} else {
		log.Warn("INVENTORY_GRPC_ADDR is not set: admissions ignore the units left, and no queue is marked SOLD_OUT")
	}
	if cfg.PaymentGRPCAddr != "" {
		conn, err := grpcx.Dial(grpcx.ClientConfig{
			Target: cfg.PaymentGRPCAddr, Tokens: authn.NewServiceTokenSource(serviceKey, serviceName, "payment"),
			Timeout: cfg.PressureInterval,
		})
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		admission.Pressure = queue.NewPressureWatch(payment.NewClient(conn), cfg.PressureInterval, qm, log)
		admission.AIMD = queue.AIMDConfig{
			LatencySLO: cfg.AIMDLatencySLO, MaxErrorRatio: cfg.AIMDMaxErrorRatio, MinCalls: cfg.AIMDMinCalls,
			Cooldown: cfg.AIMDCooldown, Step: cfg.AIMDStep, Floor: cfg.AIMDFloor, StaleAfter: 5 * cfg.PressureInterval,
		}
		background = append(background, admission.Pressure)
		log.Info("admission adapts to the payment provider's pressure (AIMD)", "addr", cfg.PaymentGRPCAddr,
			"latency_slo", cfg.AIMDLatencySLO, "max_error_ratio", cfg.AIMDMaxErrorRatio, "cooldown", cfg.AIMDCooldown)
	} else {
		log.Warn("PAYMENT_GRPC_ADDR is not set: admissions ignore the payment provider's pressure")
	}

	return app.Run(ctx, log, hc, cfg.HTTP.DrainDelay, append([]app.Component{
		httpx.NewServer("public", cfg.HTTP.Addr, public, cfg.HTTP, log),
		httpx.NewServer("admin", cfg.HTTP.AdminAddr, admin, cfg.HTTP, log, httpx.WithWriteTimeout(90*time.Second)),
		queue.NewOpener(store, cfg.OpenCheckInterval, qm, log),
		queue.NewAdmission(store, pool, admission, qm, log),
	}, background...)...)
}
