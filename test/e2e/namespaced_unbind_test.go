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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// TestSlimCoreNamespacedUnbindInUse deletes a Binding whose namespace still has
// an instance. Nothing may happen to the instance or its copy, and it goes on
// being synced, until somebody deletes it. Only then the Binding goes.
func TestSlimCoreNamespacedUnbindInUse(t *testing.T) {
	env := framework.Start(t)
	ctx := context.Background()
	connectWidgets(t, env, ctx)
	require.NoError(t, env.ConsumerClient.Create(ctx, namespacedWidgetBinding("default")))
	waitNamespacedBindingReady(t, env, ctx, "default")
	widgets := env.ConsumerDyn.Resource(framework.WidgetGVR()).Namespace("default")
	_, err := widgets.Create(ctx, nsWidget("default", "w1"), metav1.CreateOptions{})
	require.NoError(t, err)
	waitProviderCopy(t, env, ctx, "default", "w1", true)

	require.NoError(t, env.ConsumerClient.Delete(ctx, namespacedWidgetBinding("default")))
	key := client.ObjectKey{Namespace: "default", Name: "widgets"}
	require.Eventually(t, func() bool {
		b := &corev1alpha1.Binding{}
		if err := env.ConsumerClient.Get(ctx, key, b); err != nil {
			return false
		}
		ready := apimeta.FindStatusCondition(b.Status.Conditions, corev1alpha1.ConditionReady)
		return ready != nil && ready.Status == metav1.ConditionTrue && strings.Contains(ready.Message, "1 widgets still here")
	}, 30*time.Second, 200*time.Millisecond, "the Binding should stay and say why")

	// Still served: a change reaches the provider.
	w, err := widgets.Get(ctx, "w1", metav1.GetOptions{})
	require.NoError(t, err)
	require.NoError(t, unstructured.SetNestedField(w.Object, "large", "spec", "size"))
	_, err = widgets.Update(ctx, w, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		p, err := env.ProviderDyn.Resource(framework.WidgetGVR()).Namespace("default").Get(ctx, "w1", metav1.GetOptions{})
		if err != nil {
			return false
		}
		size, _, _ := unstructured.NestedString(p.Object, "spec", "size")
		return size == "large"
	}, 30*time.Second, 200*time.Millisecond, "a change should still reach the provider")

	require.NoError(t, widgets.Delete(ctx, "w1", metav1.DeleteOptions{}))
	waitProviderCopy(t, env, ctx, "default", "w1", false)
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(env.ConsumerClient.Get(ctx, key, &corev1alpha1.Binding{}))
	}, 30*time.Second, 200*time.Millisecond, "the Binding should go with its last instance")
}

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
	require.NoError(t, widgets.Namespace("default").Delete(ctx, "w1", metav1.DeleteOptions{}))
	waitProviderCopy(t, env, ctx, "default", "w1", false)
	waitProviderCopy(t, env, ctx, "team-b", "w1", true)
}
