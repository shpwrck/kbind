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
	"time"

	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// TestSlimCoreCRDDeletion deletes the CRD on the consumer while an instance
// still has the syncer's finalizer. Kubernetes keeps the CRD until its instances
// are gone, so the syncer has to go on until then.
func TestSlimCoreCRDDeletion(t *testing.T) {
	env := framework.Start(t)
	ctx := context.Background()
	gvr := env.InstallExportedWidgetCRD(t)

	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1alpha1.Connection{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-provider"},
		Spec: corev1alpha1.ConnectionSpec{
			KubeconfigSecretRef: corev1alpha1.SecretKeyRef{Namespace: framework.KbindNamespace, Name: "demo-provider-kubeconfig", Key: "kubeconfig"},
			Schema:              corev1alpha1.SchemaPolicy{Source: corev1alpha1.SchemaSourceCRD},
		},
	}))
	// A namespaced Binding: it leaves the CRD to its owner.
	require.NoError(t, env.ConsumerClient.Create(ctx, namespacedWidgetBinding(instanceNS)))
	waitNamespacedBindingReady(t, env, ctx, instanceNS)
	_, err := env.ConsumerDyn.Resource(gvr).Namespace(instanceNS).Create(ctx, widget("w1", "small"), metav1.CreateOptions{})
	require.NoError(t, err)
	waitProviderCopy(t, env, ctx, instanceNS, "w1", true)

	// The Binding would pull the CRD again, so stop that first.
	conn := &corev1alpha1.Connection{}
	require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKey{Name: "demo-provider"}, conn))
	conn.Spec.Schema.PullPolicy = corev1alpha1.PullPolicyNone
	require.NoError(t, env.ConsumerClient.Update(ctx, conn))

	crd := &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: widgetCRDName}}
	require.NoError(t, env.ConsumerClient.Delete(ctx, crd))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(env.ConsumerClient.Get(ctx, client.ObjectKey{Name: widgetCRDName}, &apiextensionsv1.CustomResourceDefinition{}))
	}, 30*time.Second, 200*time.Millisecond, "the CRD should go once the syncer has released its instances")
	waitProviderCopy(t, env, ctx, instanceNS, "w1", false)
}

func namespacedWidgetBinding(ns string) *corev1alpha1.Binding {
	return &corev1alpha1.Binding{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "widgets"},
		Spec: corev1alpha1.BindingSpec{
			ConnectionRef: corev1alpha1.ConnectionRef{Name: "demo-provider"},
			APIs:          []corev1alpha1.APIRef{{Name: widgetCRDName}},
		},
	}
}

func waitNamespacedBindingReady(t *testing.T, env *framework.Env, ctx context.Context, ns string) {
	t.Helper()
	framework.WaitForConditionTrue(t, func() ([]metav1.Condition, error) {
		b := &corev1alpha1.Binding{}
		err := env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: "widgets"}, b)
		return b.Status.Conditions, err
	}, corev1alpha1.ConditionReady)
}

// waitProviderCopy waits until the provider has the Widget, or no longer has it.
func waitProviderCopy(t *testing.T, env *framework.Env, ctx context.Context, ns, name string, there bool) {
	t.Helper()
	gvr := framework.WidgetGVR()
	require.Eventually(t, func() bool {
		_, err := env.ProviderDyn.Resource(gvr).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
		if there {
			return err == nil
		}
		return apierrors.IsNotFound(err)
	}, 30*time.Second, 200*time.Millisecond, "provider copy of %s/%s: want there=%v", ns, name, there)
}
