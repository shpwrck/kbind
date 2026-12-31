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
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/kbind-dev/kbind/sdk/v2/apis/core/v1alpha1"
	"github.com/kbind-dev/kbind/v2/test/e2e/framework"
)

// TestSlimCoreSignal has a ConfigMap stand for an object whose controller reads
// the related Secrets without watching them. The konnector may read one Secret
// only, as in TestSlimCoreOneSecret, so the signal needs no right to read any.
func TestSlimCoreSignal(t *testing.T) {
	env := framework.StartWith(t, framework.Options{
		OneSecret: true,
		Signal:    "configmaps.v1.:reads=logins",
		ConsumerRules: limitedRules(
			rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"demo-provider-kubeconfig"}, Verbs: []string{"get", "list", "watch"}},
			rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"create", "patch", "deletecollection"}},
			rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"list", "patch"}},
		),
	})
	ctx := context.Background()
	reads := map[string]string{"reads": "logins"}
	for _, cm := range []*corev1.ConfigMap{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "reader", Labels: reads}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "no-reader"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: "reader", Labels: reads}},
	} {
		require.NoError(t, env.ConsumerClient.Create(ctx, cm))
	}

	// signals returns the object's version, and the signals on it by binding.
	signals := func(namespace, name string) (string, map[string]string) {
		cm := &corev1.ConfigMap{}
		require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, cm))
		found := map[string]string{}
		for k, v := range cm.Annotations {
			if uid, ok := strings.CutPrefix(k, "signal.core.kbind.io/"); ok {
				found[uid] = v
			}
		}
		return cm.ResourceVersion, found
	}

	connectWidgets(t, env, ctx)
	require.NoError(t, env.ConsumerClient.Create(ctx, widgetBindingWithSecrets("default")))
	waitNamespacedBindingReady(t, env, ctx, "default")
	b := &corev1alpha1.Binding{}
	require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKeyFromObject(namespacedWidgetBinding("default")), b))
	uid := string(b.UID)

	// changedFrom waits until the binding's signal is another one, and returns it.
	changedFrom := func(t *testing.T, before string) string {
		t.Helper()
		var now string
		require.Eventually(t, func() bool {
			_, s := signals("default", "reader")
			now = s[uid]
			return now != "" && now != before
		}, 30*time.Second, 200*time.Millisecond, "the signal should change")
		return now
	}
	last := changedFrom(t, "")

	t.Run("a Secret that arrives", func(t *testing.T) {
		createProviderLogin(t, env, ctx, "w1-login", "one")
		last = changedFrom(t, last)
		// The signal comes after the Secret, or the controller would look too early.
		s := &corev1.Secret{}
		require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: "w1-login"}, s))
		require.Equal(t, "one", string(s.Data["token"]))
	})

	t.Run("a Secret that changes", func(t *testing.T) {
		s := &corev1.Secret{}
		require.NoError(t, env.ProviderClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: "w1-login"}, s))
		s.Data["token"] = []byte("changed")
		require.NoError(t, env.ProviderClient.Update(ctx, s))
		last = changedFrom(t, last)
		require.NoError(t, env.ConsumerClient.Get(ctx, client.ObjectKey{Namespace: "default", Name: "w1-login"}, s))
		require.Equal(t, "changed", string(s.Data["token"]))
	})

	t.Run("nothing changes, no signal", func(t *testing.T) {
		before, _ := signals("default", "reader")
		time.Sleep(4 * time.Second) // four resyncs
		after, _ := signals("default", "reader")
		require.Equal(t, before, after)
	})

	t.Run("a Secret that goes", func(t *testing.T) {
		require.NoError(t, env.ProviderClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "w1-login"}}))
		last = changedFrom(t, last)
		waitConsumerSecretGone(t, env, ctx, "w1-login")
	})

	t.Run("no other object gets one", func(t *testing.T) {
		_, unlabelled := signals("default", "no-reader")
		require.Empty(t, unlabelled)
		_, elsewhere := signals("kube-system", "reader")
		require.Empty(t, elsewhere)
	})

	t.Run("the Binding takes its signal along", func(t *testing.T) {
		require.NoError(t, env.ConsumerClient.Delete(ctx, namespacedWidgetBinding("default")))
		require.Eventually(t, func() bool {
			_, s := signals("default", "reader")
			return len(s) == 0
		}, 30*time.Second, 200*time.Millisecond, "the signal should go with the Binding")
	})
}

// TestSlimCoreSignalRefused checks that Secrets arrive although the konnector
// has no right to signal.
func TestSlimCoreSignalRefused(t *testing.T) {
	env := framework.StartWith(t, framework.Options{
		Signal: "configmaps.v1.:reads=logins",
		ConsumerRules: limitedRules(
			rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"*"}},
		),
	})
	ctx := context.Background()
	connectWidgets(t, env, ctx)
	require.NoError(t, env.ConsumerClient.Create(ctx, widgetBindingWithSecrets("default")))
	createProviderLogin(t, env, ctx, "w1-login", "one")
	waitConsumerToken(t, env, ctx, "w1-login", "one")
	waitNamespacedBindingReady(t, env, ctx, "default")
}
