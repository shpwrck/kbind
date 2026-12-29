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

package e2e

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// connectWidgets connects the consumer to a provider that exports Widgets.
func connectWidgets(t *testing.T, env *framework.Env, ctx context.Context) {
	t.Helper()
	env.InstallExportedWidgetCRD(t)
	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1alpha1.Connection{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-provider"},
		Spec: corev1alpha1.ConnectionSpec{
			KubeconfigSecretRef: corev1alpha1.SecretKeyRef{Namespace: framework.KbindNamespace, Name: "demo-provider-kubeconfig", Key: "kubeconfig"},
			Schema:              corev1alpha1.SchemaPolicy{Source: corev1alpha1.SchemaSourceCRD},
		},
	}))
}

// TestSlimCoreNamespacedUnbindBesideOthers deletes one of two Bindings for the
// same API in different namespaces. The one that stays covers nothing in the
// other's namespace, so the deleted one has to clean up there.
func TestSlimCoreNamespacedUnbindBesideOthers(t *testing.T) {
	env := framework.Start(t)
	ctx := context.Background()
	connectWidgets(t, env, ctx)
	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}}))
	widgets := env.ConsumerDyn.Resource(framework.WidgetGVR())
	for _, ns := range []string{"default", "team-b"} {
		require.NoError(t, env.ConsumerClient.Create(ctx, namespacedWidgetBinding(ns)))
		waitNamespacedBindingReady(t, env, ctx, ns)
		_, err := widgets.Namespace(ns).Create(ctx, nsWidget(ns, "w1"), metav1.CreateOptions{})
		require.NoError(t, err)
		waitProviderCopy(t, env, ctx, ns, "w1", true)
	}

	require.NoError(t, env.ConsumerClient.Delete(ctx, namespacedWidgetBinding("default")))
	waitProviderCopy(t, env, ctx, "default", "w1", false)
	waitProviderCopy(t, env, ctx, "team-b", "w1", true)
}
