// The two fixed Deployments, their Services, and Secrets: rendering and
// create-or-update drift. Topology changes never touch these — a rollout
// happens only for pod-spec changes (images, resources, probes).
package apply
