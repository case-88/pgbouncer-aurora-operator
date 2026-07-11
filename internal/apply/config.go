// Role ConfigMap publishing. Same payload never bumps the generation:
// hosts are trimmed, deduplicated, and identity-sorted before comparison,
// so representation changes alone never publish.
package apply
