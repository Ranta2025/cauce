// Package sim simulates a partitioned network of replicas that reconcile only through the real
// operation log.
//
// It exists to test the claim the merge tests cannot: that the transport, the cursor and the log
// together converge, not only the pure join. Every operation a replica learns travels through
// Network.Sync — push to the shared log, then pull by cursor — so a bug in the sync path shows up
// here even when the merge itself is correct.
//
// The run is deterministic: the same seed and the same call order produce the same drops, the same
// reorders and the same digests. That is what lets a failing test print a scenario and be replayed
// from that string alone.
package sim
