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

package binding

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	ctrl "sigs.k8s.io/controller-runtime"
)

// annotationSignalPrefix starts the annotation that a signal changes. The UID
// of the binding follows, so that each binding has its own.
const annotationSignalPrefix = "signal.core.kbind.io/"

// Signal names consumer objects whose controller reads the related Secrets and
// ConfigMaps, but doesn't watch them. When some of a binding arrive, change or
// go, the konnector changes an annotation on these objects in the binding's
// namespace, and that makes their controller look.
type Signal struct {
	Resource schema.GroupVersionResource
	Selector labels.Selector
}

// ParseSignal reads RESOURCE.VERSION.GROUP or RESOURCE.VERSION.GROUP:SELECTOR.
func ParseSignal(s string) (*Signal, error) {
	resource, selector, _ := strings.Cut(s, ":")
	gvr, _ := schema.ParseResourceArg(resource)
	if gvr == nil {
		return nil, fmt.Errorf("%q isn't RESOURCE.VERSION.GROUP", resource)
	}
	sel, err := labels.Parse(selector)
	if err != nil {
		return nil, fmt.Errorf("selector of %q: %w", resource, err)
	}
	return &Signal{Resource: *gvr, Selector: sel}, nil
}

// signalValue stands for what a binding has brought. It changes with every
// change of a source object, and says nothing about the content.
func signalValue(sources []*unstructured.Unstructured) string {
	versions := make([]string, 0, len(sources))
	for _, o := range sources {
		versions = append(versions, fmt.Sprintf("%s/%s/%s/%s/%s", o.GetKind(), o.GetNamespace(), o.GetName(), o.GetUID(), o.GetResourceVersion()))
	}
	sort.Strings(versions)
	sum := sha256.Sum256([]byte(strings.Join(versions, "\n")))
	return hex.EncodeToString(sum[:8])
}

// sendSignal writes value into the binding's annotation on the objects to
// signal, or takes the annotation away if value is empty. It changes nothing
// where the value is there already, so it can run at every resync. A signal
// only saves time, so a refused one is logged and holds up nothing.
func (b *base) sendSignal(ctx context.Context, namespace, bindingUID, value string) error {
	if b.signal == nil {
		return nil
	}
	log := ctrl.LoggerFrom(ctx).WithValues("resource", b.signal.Resource.String())
	ri := b.dyn.Resource(b.signal.Resource)
	var lister dynamicLister = ri
	if namespace != "" {
		lister = ri.Namespace(namespace)
	}
	list, err := lister.List(ctx, metav1.ListOptions{LabelSelector: b.signal.Selector.String()})
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		log.Error(err, "no signal sent")
		return nil
	}
	if err != nil {
		return fmt.Errorf("listing %s to signal: %w", b.signal.Resource.Resource, err)
	}

	key := annotationSignalPrefix + bindingUID
	var annotation any // null takes it away
	if value != "" {
		annotation = value
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]any{key: annotation}}})
	if err != nil {
		return err
	}
	for i := range list.Items {
		o := &list.Items[i]
		if o.GetDeletionTimestamp() != nil || o.GetAnnotations()[key] == value {
			continue
		}
		var target dynamic.ResourceInterface = ri
		if o.GetNamespace() != "" {
			target = ri.Namespace(o.GetNamespace())
		}
		_, err := target.Patch(ctx, o.GetName(), types.MergePatchType, patch, metav1.PatchOptions{FieldManager: relatedFieldOwner})
		switch {
		case apierrors.IsForbidden(err) || apierrors.IsInvalid(err):
			log.Error(err, "no signal sent", "namespace", o.GetNamespace(), "name", o.GetName())
		case err != nil && !apierrors.IsNotFound(err):
			return fmt.Errorf("signalling %s/%s: %w", o.GetNamespace(), o.GetName(), err)
		}
	}
	return nil
}
