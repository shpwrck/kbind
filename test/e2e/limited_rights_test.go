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
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// TestSlimCoreOneSecret runs a konnector that may read one Secret on the
// consumer, the provider's kubeconfig, and write others without reading them. An
// admission policy keeps it away from Secrets that it didn't bring.
func TestSlimCoreOneSecret(t *testing.T) {
	env := framework.StartWith(t, framework.Options{OneSecret: true, ConsumerRules: limitedRules(
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"demo-provider-kubeconfig"}, Verbs: []string{"get", "list", "watch"}},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"create", "patch", "deletecollection"}},
	)})
	ctx := context.Background()

	fail := admissionv1.Fail
	require.NoError(t, env.ConsumerClient.Create(ctx, &admissionv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "own-secrets"},
		Spec: admissionv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: &fail,
			MatchConstraints: &admissionv1.MatchResources{ResourceRules: []admissionv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionv1.RuleWithOperations{
					Operations: []admissionv1.OperationType{admissionv1.Create, admissionv1.Update, admissionv1.Delete},
					Rule:       admissionv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"secrets"}},
				},
			}}},
			MatchConditions: []admissionv1.MatchCondition{{Name: "the-konnector", Expression: "request.userInfo.username == 'limited-konnector'"}},
			Validations: []admissionv1.Validation{{
				Expression: "[object, oldObject].filter(o, o != null).all(o, has(o.metadata.labels) && 'core.kbind.io/related-binding' in o.metadata.labels)",
			}},
		},
	}))
	require.NoError(t, env.ConsumerClient.Create(ctx, &admissionv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "own-secrets"},
		Spec:       admissionv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: "own-secrets", ValidationActions: []admissionv1.ValidationAction{admissionv1.Deny}},
	}))
	require.NoError(t, env.ConsumerClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "foreign"},
		StringData: map[string]string{"token": "mine"},
	}))
	time.Sleep(3 * time.Second) // until the API server applies a new policy

	connectWidgets(t, env, ctx)
	createProviderLogin(t, env, ctx, "foreign", "theirs")
	createProviderLogin(t, env, ctx, "w1-login", "one")
	createProviderLogin(t, env, ctx, "w2-login", "two")
	require.NoError(t, env.ConsumerClient.Create(ctx, widgetBindingWithSecrets("default")))
	waitNamespacedBindingReady(t, env, ctx, "default")
	waitConsumerToken(t, env, ctx, "w1-login", "one")
	waitConsumerToken(t, env, ctx, "w2-login", "two")

	t.Run("a changed Secret arrives", func(t *testing.T) {
		s := &corev1.Secret{}
		require.NoError(t, env.ProviderClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: "w1-login"}, s))
		s.Data["token"] = []byte("changed")
		require.NoError(t, env.ProviderClient.Update(ctx, s))
		waitConsumerToken(t, env, ctx, "w1-login", "changed")
	})

	t.Run("a Secret that is gone at the provider goes, and no other", func(t *testing.T) {
		require.NoError(t, env.ProviderClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "w1-login"}}))
		waitConsumerSecretGone(t, env, ctx, "w1-login")
		waitConsumerToken(t, env, ctx, "w2-login", "two")
	})

	t.Run("the Binding takes its Secrets along, and no other", func(t *testing.T) {
		require.NoError(t, env.ConsumerClient.Delete(ctx, namespacedWidgetBinding("default")))
		waitConsumerSecretGone(t, env, ctx, "w2-login")
		waitConsumerToken(t, env, ctx, "foreign", "mine")
	})

	t.Run("the kubeconfig Secret got no finalizer", func(t *testing.T) {
		s := &corev1.Secret{}
		require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: framework.KbindNamespace, Name: "demo-provider-kubeconfig"}, s))
		require.Empty(t, s.Finalizers)
	})
}

func waitConsumerSecretGone(t *testing.T, env *framework.Env, ctx context.Context, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, &corev1.Secret{}))
	}, 30*time.Second, 200*time.Millisecond, "consumer Secret %s should go", name)
}
