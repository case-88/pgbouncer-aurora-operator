// Kubernetes reads for one pass: the two Deployments, their Pods and acks,
// the published role ConfigMaps, and Secrets. One List per kind per pass.
package observe
