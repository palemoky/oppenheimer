// Command podstat 是每个节点一份的采集程序（设计文档 6b-pod-stats）：被 Prometheus 抓的时候扫一遍 /proc，
// 输出按 Pod 的 TCP 重传计数和按容器、按 origin 的匿名内存。Pod 的名字从本节点 Pod 的 informer 查。
//
// 不读 cmdline、environ，也不输出进程名：hostPID 让它看得见节点上全部进程。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/services/agent/internal/podstat"
)

const serviceName = "podstat"

const (
	// shutdownTimeout 是停止时等在途的抓取做完的最长时间。
	shutdownTimeout = 5 * time.Second
)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

type config struct {
	listen     string
	procDir    string
	node       string
	kubeconfig string
}

func run(args []string, stderr io.Writer) int {
	var cfg config
	var logLevel string
	fs := flag.NewFlagSet(serviceName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.listen, "listen", ":9750", "address to listen on")
	fs.StringVar(&cfg.procDir, "proc", "/proc", "procfs root (the host's, so the pod needs hostPID)")
	fs.StringVar(&cfg.node, "node", os.Getenv("NODE_NAME"), "this node's name (default $NODE_NAME)")
	fs.StringVar(&cfg.kubeconfig, "kubeconfig", "", "kubeconfig file; empty uses the in-cluster service account")
	fs.StringVar(&logLevel, "log-level", "", "log level: debug, info, warn, error (default $"+logx.LevelEnv+", else info)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if logLevel == "" {
		logLevel = os.Getenv(logx.LevelEnv)
	}
	logger := logx.New(serviceName, stderr, logx.ParseLevel(logLevel))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, cfg, logger); err != nil {
		logger.ErrorContext(ctx, "podstat failed", "error", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg config, logger *slog.Logger) error {
	if cfg.node == "" {
		return errors.New("config: -node or $NODE_NAME is required")
	}
	root, err := os.OpenRoot(cfg.procDir)
	if err != nil {
		return fmt.Errorf("open proc: %w", err)
	}
	defer func() { _ = root.Close() }()

	restCfg, err := kubeConfig(cfg.kubeconfig)
	if err != nil {
		return fmt.Errorf("kube config: %w", err)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return fmt.Errorf("kube client: %w", err)
	}
	pods, err := podstat.NewPodIndex(client, cfg.node)
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", podstat.NewExporter(podstat.NewScanner(root, pods), cfg.node, logger))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	// 没同步完时查不到 Pod，扫出来的全是跳过的：不让 Prometheus 抓到一份空的。
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !pods.HasSynced() {
			http.Error(w, "pod cache not synced", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	srv := &http.Server{
		Addr:              cfg.listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	served := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() { pods.Run(runCtx) })
	wg.Go(func() { served <- srv.Serve(ln) })
	logger.InfoContext(ctx, "podstat listening", "addr", ln.Addr().String(), "node", cfg.node, "proc", cfg.procDir)

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-served:
	}
	shutCtx, shutCancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer shutCancel()
	if err := srv.Shutdown(shutCtx); err != nil {
		logger.WarnContext(ctx, "shutdown", "error", err)
	}
	cancel()
	wg.Wait()
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", serveErr)
	}
	return nil
}

func kubeConfig(path string) (*rest.Config, error) {
	var cfg *rest.Config
	var err error
	if path == "" {
		cfg, err = rest.InClusterConfig()
	} else {
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	}
	if err != nil {
		return nil, err
	}
	cfg.UserAgent = serviceName
	return cfg, nil
}
