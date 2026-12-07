package ledger

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	DefaultName  = "kubeml-ledger"
	IdentityName = "kubeml-ledger-identity"
)

// OpenBoundStore uses the live provisioning record, never a cached ledger UID.
// Only the leader should call it. The immutable binding remains the source of
// authority even if either ConfigMap goes missing or ledger bytes are damaged.
func OpenBoundStore(ctx context.Context, live client.Client, cfg *rest.Config, ns string) (*Store, error) {
	var identity corev1.ConfigMap
	if err := live.Get(ctx, client.ObjectKey{Namespace: ns, Name: IdentityName}, &identity); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalid("provisioned ledger identity is missing")
		}
		return nil, err
	}
	if !validUID(identity.UID) || identity.ResourceVersion == "" || !identity.DeletionTimestamp.IsZero() || len(identity.BinaryData) != 0 {
		return nil, invalid("invalid ledger identity ConfigMap")
	}
	if len(identity.Data) == 0 && !ptr.Deref(identity.Immutable, false) {
		var original corev1.ConfigMap
		if err := live.Get(ctx, client.ObjectKey{Namespace: ns, Name: DefaultName}, &original); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, invalid("provisioned ledger is missing")
			}
			return nil, err
		}
		if !validUID(original.UID) || original.ResourceVersion == "" || !original.DeletionTimestamp.IsZero() ||
			ptr.Deref(original.Immutable, false) || !pristine(&original) {
			return nil, invalid("cannot bind a non-pristine ledger")
		}
		if err := checkBootstrap(ctx, live, ns); err != nil {
			return nil, err
		}
		// The provisioning GETs carry exact UID/RV. If the original changes
		// after this read, BeginEpoch will not accept its bootstrap token.
		identity.Data = map[string]string{"bindingUID": string(identity.UID), "ledgerUID": string(original.UID), "initialResourceVersion": original.ResourceVersion}
		identity.Immutable = ptr.To(true)
		if err := live.Update(ctx, &identity); err != nil {
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				return nil, ErrConflict
			}
			return nil, err
		}
	}
	uid := types.UID(identity.Data["ledgerUID"])
	rv := identity.Data["initialResourceVersion"]
	if !ptr.Deref(identity.Immutable, false) || len(identity.Data) != 3 || identity.Data["bindingUID"] != string(identity.UID) || !validUID(uid) || rv == "" {
		return nil, invalid("invalid immutable ledger binding")
	}
	store, err := NewStore(cfg, ns, DefaultName, uid, rv)
	if err != nil {
		return nil, err
	}
	// Pin the binding in the ledger's digested wire payload as well. A
	// replacement identity cannot re-authorize the surviving original ledger
	// even if the replacement's data claims its own newly assigned UID.
	store.identityUID = identity.UID
	return store, nil
}
