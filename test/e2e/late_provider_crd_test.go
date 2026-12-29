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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// TestSlimCoreLateProviderCRD has the CRD on the consumer from the start, and on
// the provider only after controller-runtime's default cache sync timeout of two
// minutes. The syncer must still be waiting then. It really takes that long, so
// it runs in parallel to other tests.
func TestSlimCoreLateProviderCRD(t *testing.T) {
	t.Parallel()
	env := framework.Start(t)
	ctx := context.Background()

	crd := framework.ExportedWidgetCRD()
	crd.Labels[corev1alpha1.LabelManaged] = "true"
	crd.Annotations = map[string]string{corev1alpha1.AnnotationConnection: "demo-provider"}
	require.NoError(t, env.ConsumerClient.Create(ctx, crd))
	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1alpha1.Connection{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-provider"},
		Spec: corev1alpha1.ConnectionSpec{
			KubeconfigSecretRef: corev1alpha1.SecretKeyRef{Namespace: framework.KbindNamespace, Name: "demo-provider-kubeconfig", Key: "kubeconfig"},
			Schema:              corev1alpha1.SchemaPolicy{Source: corev1alpha1.SchemaSourceCRD, PullPolicy: corev1alpha1.PullPolicyNone},
		},
	}))
	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1alpha1.ClusterBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "widgets"},
		Spec: corev1alpha1.BindingSpec{
			ConnectionRef: corev1alpha1.ConnectionRef{Name: "demo-provider"},
			APIs:          []corev1alpha1.APIRef{{Name: widgetCRDName}},
		},
	}))
	framework.WaitForConditionTrue(t, func() ([]metav1.Condition, error) {
		conn := &corev1alpha1.Connection{}
		err := env.ConsumerClient.Get(ctx, client.ObjectKey{Name: "demo-provider"}, conn)
		return conn.Status.Conditions, err
	}, corev1alpha1.ConditionReady)

	time.Sleep(2*time.Minute + 10*time.Second)

	env.InstallExportedWidgetCRD(t)
	waitBindingReady(t, env, ctx)
	gvr := schema.GroupVersionResource{Group: "example.org", Version: "v1", Resource: "widgets"}
	_, err := env.ConsumerDyn.Resource(gvr).Namespace(instanceNS).Create(ctx, widget("late", "small"), metav1.CreateOptions{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := env.ProviderDyn.Resource(gvr).Namespace(instanceNS).Get(ctx, "late", metav1.GetOptions{})
		return err == nil
	}, 60*time.Second, 200*time.Millisecond, "an instance should sync although the provider got the CRD late")
}
