package cmd

import (
	"context"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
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

func KubernetesCursorClient(config *rest.Config, m *metrics.Metrics) (coordinationclient.CoordinationV1Interface, error) {
	clients, err := newKubernetesClients(config, m)
	return clients.cursor, err
}

func RunTerm(ctx context.Context, q *job.Controller, gh *github.Client, scheduled func(context.Context)) {
	runTerm(ctx, q, gh, scheduled)
}

func ResolvePrincipal(ctx context.Context, lookup func(context.Context) (int64, error)) (string, error) {
	p := &provider{principal: lookup}
	var binding vcs.Binding
	q := jobQueue{bind: func(ctx context.Context) error { var err error; binding, err = p.resolveBinding(ctx); return err }}
	err := q.awaitBinding(ctx)
	return binding.Principal, err
}
