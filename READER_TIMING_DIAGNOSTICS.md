# Reader timing diagnostic branch

This branch starts at the exact v0.7.0 commit
`c27f00c6cf750d2d0564349b3039d19aa3925e7c`. It adds opt-in observation to the
original reader. It does not change socket options, timeout values, polling
intervals, await expressions, message framing or queue operations.

Call `ReaderTimingTrace.Start()` before a diagnostic trial. This allocates a
fixed 600,000-entry buffer. It is disabled by default. Call
`ReaderTimingTrace.Stop()` after control has stopped, then export the returned
capture from application or Editor diagnostic code. No file I/O or console
logging occurs in the reader's trace path. Do not call Start/Stop repeatedly
during active control. Trace operations add CPU and memory overhead.

Samples use Stopwatch ticks and include reader ID, message sequence, managed
thread ID, event, read stage, byte progress, requested length and queue depth.
Decoded and dispatch events also carry the existing topic string and an FNV-1a
hash of the final 48 payload bytes, or the entire payload when shorter.
No payload buffer is retained. The hash is for timing correlation, not security.

Pair events within the same reader, message and stage. DelayBegin/DelayEnd
measure the actual await duration with the requested polling interval recorded
in Length. ReadBegin/ReadEnd bracket the original ReadAsync expression and
record total bytes read so far. StageBegin/StageEnd cover each framing field.
Decoded marks a complete frame. EnqueueBegin/EnqueueEnd bracket the original
ConcurrentQueue.Enqueue. Dispatch records the existing main-thread dequeue.

The decoder starts reading the next topic length before its packet arrives.
Waiting there can be normal network idle time. A long delay alone is not proof
of a scheduler fault. Correlate the event with packet arrival/ACK timestamps
and the decoded frame's payload hash before attributing the delay.

The capture reports overflow in Dropped. Overflow drops diagnostic samples,
not ROS messages. A trace that overflowed must not be used to claim an event
was absent. Stop waits for in-progress trace writes before returning its buffer.
No additional cancellation handling or exception recovery is installed.

This is a diagnostic feature branch, not a release. Use a remote Git package
reference when integrating it. Restore the normal pinned dependency after the
investigation if reader diagnostics are no longer needed.
