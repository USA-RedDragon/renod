package cmd

import (
	"context"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func KubernetesLimiters(config *rest.Config, m *metrics.Metrics) (jobs, watch, secrets, leases, cursor flowcontrol.RateLimiter, err error) {
	clients, err := newKubernetesClients(config, m)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	return clients.jobs.RESTClient().GetRateLimiter(), clients.watch.RESTClient().GetRateLimiter(),
		clients.secrets.RESTClient().GetRateLimiter(), clients.leases.RESTClient().GetRateLimiter(),
		clients.cursor.RESTClient().GetRateLimiter(), nil
}

func RunTerm(ctx context.Context, q *job.Controller, gh *github.Client, scheduled func(context.Context)) {
	runTerm(ctx, q, gh, scheduled)
}
