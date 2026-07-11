// The reconcile pump: load -> observe -> decide -> apply -> requeue.
// The body stays a call sequence — no scenario conditionals, no host
// comparison, no state transitions, no retry policy.
package runtime
