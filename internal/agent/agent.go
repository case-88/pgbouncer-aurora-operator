// The in-pod agent loop: watch the role ConfigMap, render files, apply
// via the admin console (reload or pause/kill/reload/resume), post the
// ack. The agent never judges topology — it executes and reports.
package agent
