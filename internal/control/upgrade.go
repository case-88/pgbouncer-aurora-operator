// The agent upgrade scenario: None/Rollout/Smart over exactly two
// Deployments. Smart starts only from process startup or an explicit cron
// occurrence; topology, health, and pod events never start an upgrade.
// A live acked contract mismatch freezes mutation; a serving pod without
// any ack freezes too; a new pod's missing first ack only holds its own
// Deployment's progress.
package control
