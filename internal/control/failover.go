// The failover scenario, readable top to bottom: writer-change signal,
// evidence checks, new writer selection, apply mode, the old writer's
// re-entry into the reader list, and ack-based completion.
package control
