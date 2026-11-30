using System;
using System.Diagnostics;
using System.Threading;
using System.Globalization;
using System.IO;

namespace Unity.Robotics.ROSTCPConnector
{
    /// <summary>Opt-in, bounded, in-memory diagnostics for the existing TCP reader.</summary>
    public static class ReaderTimingTrace
    {
        public enum Kind
        {
            FrameBegin, StageBegin, DelayBegin, DelayEnd, ReadBegin, ReadEnd,
            StageEnd, Decoded, EnqueueBegin, EnqueueEnd, Dispatch, Cancelled, Error,
            SocketWriteBegin, SocketWriteEnd, Publish, Callback, Apply
        }

        public enum Stage { Frame, TopicLength, Topic, PayloadLength, Payload }

        public struct Sample
        {
            public long Tick;
            public long Message;
            public int Reader;
            public int Thread;
            public Kind Event;
            public Stage ReadStage;
            public int Position;
            public int Length;
            public int QueueDepth;
            public ulong Tail48Hash;
            public string Topic;
            public long Sequence;
        }

        public sealed class Capture
        {
            public Sample[] Samples { get; internal set; }
            public int Count { get; internal set; }
            public long Dropped { get; internal set; }
            public long StartedTick { get; internal set; }
            public long StartedUtcTicks { get; internal set; }
            public long StoppedTick { get; internal set; }
            public long Frequency { get; internal set; }
        }

        sealed class Session
        {
            public readonly Sample[] Samples;
            public readonly long StartedTick = Stopwatch.GetTimestamp();
            public readonly long StartedUtcTicks = DateTime.UtcNow.Ticks;
            public long Next;
            public int Writers;
            public volatile bool Enabled = true;
            public Session(int capacity) { Samples = new Sample[capacity]; }
        }

        static Session s_Current;
        static readonly object s_Lifecycle = new object();

        public static bool IsRecording => Volatile.Read(ref s_Current) != null;
        public static volatile bool CoalesceWrites;
        public static volatile bool DisableNagle;
        public static volatile bool EventDrivenRead;

        public static void Configure(bool coalesce, bool noDelay)
        {
            CoalesceWrites = coalesce;
            DisableNagle = noDelay;
            Start();
        }

        public static void Mark(string phase, long sequence)
        {
            if (!Enum.TryParse(phase, out Kind kind))
                throw new ArgumentException("Unknown trace phase", nameof(phase));
            Record(kind, 0, sequence);
        }

        public static void Export(string path)
        {
            var capture = Stop();
            if (capture == null) return;
            using (var output = new StreamWriter(path))
            {
                output.WriteLine("event,stage,tick,elapsed_ms,reader,message,position,length,queue_depth,topic,sequence");
                for (int i = 0; i < capture.Count; i++)
                {
                    var s = capture.Samples[i];
                    double elapsed = 1000.0 * (s.Tick - capture.StartedTick) / capture.Frequency;
                    output.WriteLine(FormattableString.Invariant(
                        $"{s.Event},{s.ReadStage},{s.Tick},{elapsed:R},{s.Reader},{s.Message},{s.Position},{s.Length},{s.QueueDepth},{s.Topic},{s.Sequence}"));
                }
            }
            File.WriteAllText(path + ".meta", FormattableString.Invariant(
                $"frequency={capture.Frequency}\ndropped={capture.Dropped}\nstart_utc_ticks={capture.StartedUtcTicks}\n"));
        }

        /// <summary>Allocate a fixed buffer before a diagnostic trial. Does not change connection settings.</summary>
        public static void Start(int capacity = 600000)
        {
            if (capacity < 1 || capacity > 2000000)
                throw new ArgumentOutOfRangeException(nameof(capacity));
            lock (s_Lifecycle)
            {
                if (s_Current != null)
                    throw new InvalidOperationException("A reader trace is already active.");
                Volatile.Write(ref s_Current, new Session(capacity));
            }
        }

        /// <summary>Stop collection and return the owned buffer for export outside active control.</summary>
        public static Capture Stop()
        {
            lock (s_Lifecycle)
            {
                var session = Interlocked.Exchange(ref s_Current, null);
                if (session == null)
                    return null;
                session.Enabled = false;
                var wait = new SpinWait();
                while (Volatile.Read(ref session.Writers) != 0)
                    wait.SpinOnce();
                return new Capture
                {
                    Samples = session.Samples,
                    Count = (int)Math.Min(session.Next, session.Samples.Length),
                    Dropped = Math.Max(0, session.Next - session.Samples.Length),
                    StartedTick = session.StartedTick,
                    StartedUtcTicks = session.StartedUtcTicks,
                    StoppedTick = Stopwatch.GetTimestamp(),
                    Frequency = Stopwatch.Frequency
                };
            }
        }

        internal static void Record(Kind kind, int reader, long message, Stage stage = Stage.Frame,
            int position = 0, int length = 0, int queueDepth = 0, string topic = null, byte[] payload = null)
        {
            var session = Volatile.Read(ref s_Current);
            if (session == null)
                return;
            Interlocked.Increment(ref session.Writers);
            try
            {
                if (!session.Enabled)
                    return;
                long tick = Stopwatch.GetTimestamp();
                long index = Interlocked.Increment(ref session.Next) - 1;
                if (index >= session.Samples.Length)
                    return;
                ulong hash = 0;
                if (payload != null)
                {
                    hash = 14695981039346656037;
                    unchecked
                    {
                        for (int i = Math.Max(0, payload.Length - 48); i < payload.Length; ++i)
                            hash = (hash ^ payload[i]) * 1099511628211;
                    }
                }
                session.Samples[index] = new Sample
                {
                    Tick = tick, Message = message, Reader = reader,
                    Thread = Thread.CurrentThread.ManagedThreadId, Event = kind, ReadStage = stage,
                    Position = position, Length = length, QueueDepth = queueDepth, Topic = topic,
                    Tail48Hash = hash,
                    Sequence = payload != null && payload.Length >= 112 &&
                        topic != null && topic.EndsWith("/step_reply", StringComparison.Ordinal)
                        ? (long)BitConverter.ToDouble(payload, payload.Length - 112) : -1
                };
            }
            finally
            {
                Interlocked.Decrement(ref session.Writers);
            }
        }
    }
}
