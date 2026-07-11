// The scenario acceptance harness — a first-class citizen. Every scenario
// (failover chain, blue/green sequence and restart, reader add/delete/
// fallback, arbitration, upgrade) runs here end to end with fake
// observations against the full observe -> control -> apply pipeline.
// A bug fix lands here as a red test before the fix.
package runtime
