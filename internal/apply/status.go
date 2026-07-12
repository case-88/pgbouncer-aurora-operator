// Status writing: copy the Decision's projection onto a fresh read of the
// CR and write it. No computation happens here.
package apply

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// WriteStatus copies the projected status onto a fresh read of the CR and
// stamps the published generations reported by this pass's publishes —
// generations are apply's bookkeeping facts, everything else is the
// projection as decided. An unchanged projection writes nothing: fast
// ticks (100ms inside a window) must not turn into an API-server write
// storm when every pass re-derives the same status.
func WriteStatus(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, projected v1alpha1.PgBouncerAuroraStatus, writer, reader PublishReport) error {
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return fmt.Errorf("read cr for status: %w", err)
	}
	projected.Desired.Writer.Generation = writer.Generation
	projected.Desired.Reader.Generation = reader.Generation
	if equality.Semantic.DeepEqual(fresh.Status, projected) {
		return nil
	}
	fresh.Status = projected
	if err := c.Status().Update(ctx, fresh); err != nil {
		return fmt.Errorf("write status: %w", err)
	}
	return nil
}
