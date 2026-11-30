using System;
using System.Diagnostics;
using System.Text;
using Unity.Profiling;
using UnityEngine;
using Debug = UnityEngine.Debug;

namespace Unity.Robotics.ROSTCPConnector
{
    public partial class ROSConnection
    {
        static readonly ProfilerMarker ControlDispatchMarker = new ProfilerMarker("Createc.ROS.DispatchControl");
        static readonly ProfilerMarker OrderedDispatchMarker = new ProfilerMarker("Createc.ROS.DispatchOrdered");
        bool m_PriorityDispatchEnabled;
        bool m_ProcessingControl;
        double m_OrderedBudgetMilliseconds;

        /// <summary>Raw control packets waiting for main-thread dispatch.</summary>
        public int PendingControlMessageCount => m_IncomingMessages.ControlCount;
        /// <summary>Ordered packets waiting for the regular Update pass.</summary>
        public int PendingOrderedMessageCount => m_IncomingMessages.OrderedCount;
        public long ReplacedControlMessageCount => m_IncomingMessages.ControlReplaced;
        public long ReplacedBackgroundMessageCount => m_IncomingMessages.BackgroundReplaced;
        public ulong DispatchedControlMessageCount { get; private set; }
        /// <summary>Local socket-arrival to dispatch delay, not source-to-Unity transport latency.</summary>
        public double LastControlDispatchDelayMilliseconds { get; private set; }

        /// <summary>Configure a topic before connecting. Never use latest-value policies for service/action events.</summary>
        public void SetIncomingMessagePolicy(string topic, IncomingMessagePolicy policy)
        {
            if (string.IsNullOrWhiteSpace(topic) || topic.StartsWith("__", StringComparison.Ordinal))
                throw new ArgumentException("Configure an ordinary ROS topic, not a protocol command.", nameof(topic));
            var state = GetTopic(topic);
            if (state != null && (state.IsService || state.IsRosService || state.IsUnityService))
                throw new ArgumentException("Service packets must retain ordered delivery.", nameof(topic));
            m_IncomingMessages.SetPolicy(topic, policy);
        }

        /// <summary>Enable priority handling. Budget zero preserves unlimited ordered processing.</summary>
        public void EnableIncomingMessageScheduling(double orderedBudgetMilliseconds)
        {
            if (double.IsNaN(orderedBudgetMilliseconds) || double.IsInfinity(orderedBudgetMilliseconds))
                throw new ArgumentOutOfRangeException(nameof(orderedBudgetMilliseconds));
            m_OrderedBudgetMilliseconds = Math.Max(0, orderedBudgetMilliseconds);
            m_PriorityDispatchEnabled = true;
        }

        /// <summary>Restore ordered delivery, retaining queued packets and their relative arrival order.</summary>
        public void DisableIncomingMessageScheduling()
        {
            m_PriorityDispatchEnabled = false;
            m_IncomingMessages.ResetPolicies();
        }

        /// <summary>Main-thread entry point used before physics. Does not run physics or connect to ROS.</summary>
        public void ProcessControlMessages()
        {
            if (!m_PriorityDispatchEnabled || !isActiveAndEnabled || m_ProcessingControl) return;
            m_ProcessingControl = true;
            try
            {
                using (ControlDispatchMarker.Auto())
                {
                    // A finite snapshot prevents a rapidly arriving stream monopolising the main thread.
                    int count = Math.Min(m_IncomingMessages.ControlCount, 64);
                    for (int i = 0; i < count && m_PriorityDispatchEnabled; i++)
                    {
                        if (!m_IncomingMessages.TryDequeueControl(out var packet)) break;
                        var state = GetTopic(packet.Topic);
                        if (state != null && (state.IsService || state.IsRosService || state.IsUnityService))
                        {
                            m_IncomingMessages.ReturnToOrdered(packet);
                            continue;
                        }
                        m_LastMessageReceivedRealtime = Time.realtimeSinceStartup;
                    if (ReaderTimingTrace.IsRecording)
                        ReaderTimingTrace.Record(ReaderTimingTrace.Kind.Dispatch, 0, 0,
                            length: packet.Contents.Length, queueDepth: PendingOrderedMessageCount + PendingControlMessageCount,
                            topic: packet.Topic, payload: packet.Contents);
                        LastControlDispatchDelayMilliseconds = (Stopwatch.GetTimestamp() - packet.ReceivedAt) * 1000.0 / Stopwatch.Frequency;
                        try { state?.OnMessageReceived(packet.Contents); }
                        catch (Exception exception) { Debug.LogException(exception); }
                        DispatchedControlMessageCount++;
                    }
                }
            }
            finally { m_ProcessingControl = false; }
        }

        void ProcessOrderedMessages()
        {
            using (OrderedDispatchMarker.Auto())
            {
                ProcessControlMessages();
                long started = Stopwatch.GetTimestamp();
                while (m_IncomingMessages.TryDequeue(out var packet))
                {
                    m_LastMessageReceivedRealtime = Time.realtimeSinceStartup;
                    if (ReaderTimingTrace.IsRecording)
                        ReaderTimingTrace.Record(ReaderTimingTrace.Kind.Dispatch, 0, 0,
                            length: packet.Contents.Length, queueDepth: PendingOrderedMessageCount + PendingControlMessageCount,
                            topic: packet.Topic, payload: packet.Contents);
                    string topic = packet.Topic;
                    byte[] contents = packet.Contents;
                    if (m_SpecialIncomingMessageHandler != null)
                        m_SpecialIncomingMessageHandler(topic, contents);
                    else if (topic.StartsWith("__", StringComparison.Ordinal))
                        ReceiveSysCommand(topic, Encoding.UTF8.GetString(contents));
                    else
                    {
                        try { GetTopic(topic)?.OnMessageReceived(contents); }
                        catch (Exception exception) { Debug.LogException(exception); }
                    }
                    ProcessControlMessages();
                    if (m_PriorityDispatchEnabled && m_OrderedBudgetMilliseconds > 0 &&
                        (Stopwatch.GetTimestamp() - started) * 1000.0 / Stopwatch.Frequency >= m_OrderedBudgetMilliseconds)
                        break;
                }
            }
        }
    }
}
