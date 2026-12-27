package cmd

import (
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func KubernetesLimiters(config *rest.Config) (jobs, watch, secrets, leases, cursor flowcontrol.RateLimiter, err error) {
	clients, err := newKubernetesClients(config)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	return clients.jobs.RESTClient().GetRateLimiter(), clients.watch.RESTClient().GetRateLimiter(),
		clients.secrets.RESTClient().GetRateLimiter(), clients.leases.RESTClient().GetRateLimiter(),
		clients.cursor.RESTClient().GetRateLimiter(), nil
}
