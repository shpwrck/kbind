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
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// limitedRules is what the konnector needs on the consumer for a namespaced
// Binding of Widgets, without any right to create namespaces. The rights on
// Secrets are the caller's.
func limitedRules(secrets ...rbacv1.PolicyRule) []rbacv1.PolicyRule {
	return append([]rbacv1.PolicyRule{
		{APIGroups: []string{"core.kbind.io"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		{APIGroups: []string{"example.org"}, Resources: []string{"*"}, Verbs: []string{"*"}},
		{APIGroups: []string{"apiextensions.k8s.io"}, Resources: []string{"customresourcedefinitions"}, Verbs: []string{"*"}},
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get", "list", "watch"}},
		{APIGroups: []string{""}, Resources: []string{"events"}, Verbs: []string{"create", "patch"}},
	}, secrets...)
}

// widgetBindingWithSecrets also brings the provider's Secrets with the label
// app=widget.
func widgetBindingWithSecrets(ns string) *corev1alpha1.Binding {
	b := namespacedWidgetBinding(ns)
	b.Spec.RelatedResources = []corev1alpha1.RelatedResource{{
		Resource:  "secrets",
		Direction: corev1alpha1.FromProvider,
		Selector: &corev1alpha1.RelatedResourceSelector{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "widget"}},
		},
	}}
	return b
}

func createProviderLogin(t *testing.T, env *framework.Env, ctx context.Context, name, token string) {
	t.Helper()
	require.NoError(t, env.ProviderClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name, Labels: map[string]string{"app": "widget"}},
		StringData: map[string]string{"token": token},
	}))
}

func waitConsumerToken(t *testing.T, env *framework.Env, ctx context.Context, name, token string) {
	t.Helper()
	require.Eventually(t, func() bool {
		s := &corev1.Secret{}
		err := env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, s)
		return err == nil && string(s.Data["token"]) == token
	}, 30*time.Second, 200*time.Millisecond, "consumer Secret %s should have the token %s", name, token)
}

// TestSlimCoreRelatedWithoutNamespaceRights syncs a related Secret into a
// namespace that is there, with a konnector that may not create any.
func TestSlimCoreRelatedWithoutNamespaceRights(t *testing.T) {
	env := framework.StartWith(t, framework.Options{ConsumerRules: limitedRules(
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"*"}},
	)})
	ctx := context.Background()
	connectWidgets(t, env, ctx)
	require.NoError(t, env.ConsumerClient.Create(ctx, widgetBindingWithSecrets("default")))
	createProviderLogin(t, env, ctx, "w1-login", "one")
	waitConsumerToken(t, env, ctx, "w1-login", "one")
}
