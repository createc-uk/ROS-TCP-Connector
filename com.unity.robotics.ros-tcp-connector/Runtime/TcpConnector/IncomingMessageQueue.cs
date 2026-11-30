using System;
using System.Collections.Generic;
using System.Diagnostics;

namespace Unity.Robotics.ROSTCPConnector
{
    /// <summary>Opt-in delivery policy for topic data. Protocol and service payloads always remain ordered.</summary>
    public enum IncomingMessagePolicy
    {
        Ordered,
        ControlLatest,
        ControlOrdered,
        Latest
    }

    internal sealed class IncomingMessageQueue
    {
        internal sealed class Packet
        {
            internal string Topic;
            internal byte[] Contents;
            internal long Sequence;
            internal long ReceivedAt;
            internal bool Coalesced;
        }

        readonly object m_Lock = new object();
        readonly LinkedList<Packet> m_Control = new LinkedList<Packet>();
        readonly LinkedList<Packet> m_Ordered = new LinkedList<Packet>();
        readonly Dictionary<string, IncomingMessagePolicy> m_Policies = new Dictionary<string, IncomingMessagePolicy>(StringComparer.Ordinal);
        readonly Dictionary<string, LinkedListNode<Packet>> m_Latest = new Dictionary<string, LinkedListNode<Packet>>(StringComparer.Ordinal);
        long m_Sequence;
        long m_ControlReplaced;
        long m_BackgroundReplaced;

        internal int ControlCount { get { lock (m_Lock) return m_Control.Count; } }
        internal int OrderedCount { get { lock (m_Lock) return m_Ordered.Count; } }
        internal long ControlReplaced { get { lock (m_Lock) return m_ControlReplaced; } }
        internal long BackgroundReplaced { get { lock (m_Lock) return m_BackgroundReplaced; } }

        internal void SetPolicy(string topic, IncomingMessagePolicy policy)
        {
            lock (m_Lock)
            {
                if (policy == IncomingMessagePolicy.Ordered) m_Policies.Remove(topic);
                else m_Policies[topic] = policy;
            }
        }

        internal void Enqueue(Tuple<string, byte[]> message, bool servicePayload = false)
        {
            var packet = new Packet { Topic = message.Item1, Contents = message.Item2, ReceivedAt = Stopwatch.GetTimestamp() };
            lock (m_Lock)
            {
                packet.Sequence = ++m_Sequence;
                var policy = IncomingMessagePolicy.Ordered;
                if (!servicePayload && !packet.Topic.StartsWith("__", StringComparison.Ordinal))
                    m_Policies.TryGetValue(packet.Topic, out policy);
                bool control = policy == IncomingMessagePolicy.ControlLatest || policy == IncomingMessagePolicy.ControlOrdered;
                packet.Coalesced = policy == IncomingMessagePolicy.ControlLatest || policy == IncomingMessagePolicy.Latest;
                if (packet.Coalesced && m_Latest.TryGetValue(packet.Topic, out var previous))
                {
                    if (previous.List == m_Control) m_ControlReplaced++;
                    else m_BackgroundReplaced++;
                    previous.List.Remove(previous);
                    m_Latest.Remove(packet.Topic);
                }
                var node = (control ? m_Control : m_Ordered).AddLast(packet);
                if (packet.Coalesced) m_Latest[packet.Topic] = node;
            }
        }

        internal bool TryDequeue(out Packet packet) => Take(m_Ordered, out packet);
        internal bool TryDequeueControl(out Packet packet) => Take(m_Control, out packet);

        bool Take(LinkedList<Packet> queue, out Packet packet)
        {
            lock (m_Lock)
            {
                var first = queue.First;
                if (first == null) { packet = null; return false; }
                packet = first.Value;
                queue.RemoveFirst();
                if (packet.Coalesced && m_Latest.TryGetValue(packet.Topic, out var node) && node == first)
                    m_Latest.Remove(packet.Topic);
                return true;
            }
        }

        // A topic may have been registered as a service after scheduling was configured.
        internal void ReturnToOrdered(Packet packet)
        {
            lock (m_Lock)
            {
                m_Policies.Remove(packet.Topic);
                packet.Coalesced = false;
                var next = m_Ordered.First;
                while (next != null && next.Value.Sequence < packet.Sequence) next = next.Next;
                if (next == null) m_Ordered.AddLast(packet); else m_Ordered.AddBefore(next, packet);
            }
        }

        internal void ResetPolicies()
        {
            lock (m_Lock)
            {
                var packets = new List<Packet>(m_Ordered.Count + m_Control.Count);
                packets.AddRange(m_Ordered);
                packets.AddRange(m_Control);
                packets.Sort((a, b) => a.Sequence.CompareTo(b.Sequence));
                m_Ordered.Clear();
                m_Control.Clear();
                m_Latest.Clear();
                m_Policies.Clear();
                foreach (var packet in packets) { packet.Coalesced = false; m_Ordered.AddLast(packet); }
            }
        }
    }
}
