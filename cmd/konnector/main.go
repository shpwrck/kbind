/*
Copyright 2026 The kbind Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Command konnector is the v2 slim-core sync engine. It runs in (or against) a
// consumer cluster, watches Connection/ClusterBinding/Binding objects, and
// bridges to provider clusters discovered from Connections.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/engine/binding"
	"github.com/kbind-dev/kbind/v2/engine/connection"
	"github.com/kbind-dev/kbind/v2/engine/provider"
	syncengine "github.com/kbind-dev/kbind/v2/engine/sync"
)

var scheme = runtime.NewScheme()

func init() {
	utilRuntimeMust(clientgoscheme.AddToScheme(scheme))
	utilRuntimeMust(apiextensionsv1.AddToScheme(scheme))
	utilRuntimeMust(corev1alpha1.AddToScheme(scheme))
}

// options holds the konnector's runtime flags.
type options struct {
	metricsAddr      string
	probeAddr        string
	leaderElect      bool
	leaderElectionID string
	kubeconfigSecret string
	bindingResync    time.Duration
	signal           string
}

func main() {
	var o options
	flag.StringVar(&o.metricsAddr, "metrics-bind-address", ":8085", "address the metric endpoint binds to")
	flag.StringVar(&o.probeAddr, "health-probe-bind-address", ":8081", "address the health/readiness probe endpoint binds to")
	flag.BoolVar(&o.leaderElect, "leader-elect", false,
		"enable leader election, ensuring only one active konnector replica (required for HA / multiple replicas)")
	flag.StringVar(&o.leaderElectionID, "leader-election-id", "konnector.kbind.io",
		"name of the Lease used for leader election")
	flag.StringVar(&o.kubeconfigSecret, "kubeconfig-secret", "",
		"NAMESPACE/NAME of the only Secret the konnector may read: the kubeconfig of its Connection. "+
			"Related Secrets are then written without reading any, and the cluster's admission rules have to protect foreign ones (empty = reads all Secrets)")
	flag.DurationVar(&o.bindingResync, "binding-resync", 30*time.Second,
		"how often a Binding looks for new or changed related Secrets and ConfigMaps")
	flag.StringVar(&o.signal, "signal", "",
		"RESOURCE.VERSION.GROUP or RESOURCE.VERSION.GROUP:SELECTOR of objects whose controller reads related Secrets or ConfigMaps without watching them. "+
			"The konnector changes an annotation on them, in the Binding's namespace, when some arrive, change or go (empty = none)")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if err := run(o); err != nil {
		ctrl.Log.Error(err, "konnector exited with error")
		os.Exit(1)
	}
}

func run(o options) error {
	ctx := ctrl.SetupSignalHandler()
	log := ctrl.Log.WithName("konnector")

	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}

	// Local (consumer) manager: owns the core CRDs and the consumer-side caches.
	// Leader election gates all consumer-side controllers, so standby replicas
	// engage no provider clusters and run no syncers until they win the lease.
	//
	// A consumer may refuse to show the konnector its Secrets. Only the one with
	// the kubeconfig is needed, so the watch can be limited to it.
	var cacheOpts cache.Options
	blind := o.kubeconfigSecret != ""
	if blind {
		namespace, name, ok := strings.Cut(o.kubeconfigSecret, "/")
		if !ok {
			return errors.New("--kubeconfig-secret has to be NAMESPACE/NAME")
		}
		cacheOpts.ByObject = map[client.Object]cache.ByObject{
			&corev1.Secret{}: {Namespaces: map[string]cache.Config{namespace: {FieldSelector: fields.OneTermEqualSelector("metadata.name", name)}}},
		}
	}
	var signal *binding.Signal
	if o.signal != "" {
		if signal, err = binding.ParseSignal(o.signal); err != nil {
			return fmt.Errorf("--signal: %w", err)
		}
	}
	localMgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                        scheme,
		Cache:                         cacheOpts,
		Metrics:                       metricsserver.Options{BindAddress: o.metricsAddr},
		HealthProbeBindAddress:        o.probeAddr,
		LeaderElection:                o.leaderElect,
		LeaderElectionID:              o.leaderElectionID,
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return err
	}
	if err := localMgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := localMgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}

	// Connection provider: each ready Connection becomes an engaged provider cluster.
	connProvider, err := provider.New(localMgr, provider.Options{})
	if err != nil {
		return err
	}

	// Multicluster manager bridging consumer <-> provider clusters.
	mcMgr, err := mcmanager.New(cfg, connProvider, mcmanager.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		return err
	}

	// Consumer-side reconcilers (run on the local manager).
	if err := (&connection.Reconciler{KeepSecretAsIs: blind}).SetupWithManager(localMgr); err != nil {
		return err
	}
	if err := (&binding.ClusterReconciler{Resync: o.bindingResync, BlindSecrets: blind, Signal: signal}).SetupWithManager(localMgr); err != nil {
		return err
	}
	if err := (&binding.NamespacedReconciler{Resync: o.bindingResync, BlindSecrets: blind, Signal: signal}).SetupWithManager(localMgr); err != nil {
		return err
	}
	if err := syncengine.SetupWithManager(localMgr, connProvider); err != nil {
		return err
	}

	log.Info("starting konnector")
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return ignoreCanceled(localMgr.Start(ctx)) })
	g.Go(func() error { return ignoreCanceled(connProvider.Run(ctx, mcMgr)) })
	g.Go(func() error { return ignoreCanceled(mcMgr.Start(ctx)) })
	return g.Wait()
}

func ignoreCanceled(err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func utilRuntimeMust(err error) {
	if err != nil {
		panic(err)
	}
}
