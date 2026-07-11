// Synchronous, bounded RDS API observation: TryAcquire -> call -> outcome
// (Success/Busy/Skipped/Timeout/Failed). Never waits on a lock, never
// holds a reconcile, never passes stale cache off as a fresh observation.
package observe
