package cmd

import (
	"fmt"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

type kubernetesClients struct {
	jobs    batchclient.BatchV1Interface
	watch   batchclient.BatchV1Interface
	secrets coreclient.CoreV1Interface
	leases  coordinationclient.CoordinationV1Interface
	cursor  coordinationclient.CoordinationV1Interface
}

func newKubernetesClients(config *rest.Config, m *metrics.Metrics) (kubernetesClients, error) {
	cfg := *config
	observeKubernetesTransport(&cfg, m)
	throttle := m.KubernetesClientThrottleDuration
	cfg.QPS, cfg.Burst, cfg.RateLimiter = rest.DefaultQPS, rest.DefaultBurst, nil
	// Allow the reflector's 5-10 minute watch plus a minute for the server to close it.
	cfg.Timeout = 11 * time.Minute
	watchClient, err := batchclient.NewForConfig(observeKubernetesThrottle(cfg, throttle))
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the Job watch client: %w", err)
	}

	cfg.Timeout = apiTimeout
	httpClient, err := rest.HTTPClientFor(&cfg)
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the Kubernetes HTTP client: %w", err)
	}
	secrets, err := coreclient.NewForConfigAndClient(observeKubernetesThrottle(cfg, throttle), httpClient)
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the Secret client: %w", err)
	}
	leases, err := coordinationclient.NewForConfigAndClient(observeKubernetesThrottle(cfg, throttle), httpClient)
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the Lease client: %w", err)
	}
	cursor, err := coordinationclient.NewForConfigAndClient(observeKubernetesThrottle(cfg, throttle), httpClient)
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the start cursor client: %w", err)
	}
	cfg.QPS = 20
	jobs, err := batchclient.NewForConfigAndClient(observeKubernetesThrottle(cfg, throttle), httpClient)
	if err != nil {
		return kubernetesClients{}, fmt.Errorf("failed to create the Job client: %w", err)
	}
	return kubernetesClients{jobs: jobs, watch: watchClient, secrets: secrets, leases: leases, cursor: cursor}, nil
}
