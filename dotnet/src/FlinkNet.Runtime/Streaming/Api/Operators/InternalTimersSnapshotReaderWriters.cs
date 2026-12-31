/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System.Globalization;
using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Readers and writers for different versions of the <see cref="InternalTimersSnapshot{TKey, TNamespace}"/>.
/// Outdated formats are also kept here for documentation of history backlog.
///
/// <list type="bullet">
/// <item><description>pre-versioned: Flink 1.4.0</description></item>
/// <item><description>v1: Flink 1.4.1</description></item>
/// <item><description>v2: Flink 1.8.0</description></item>
/// </list>
/// </summary>
[Internal]
public static class InternalTimersSnapshotReaderWriters
{
    public const int NoVersion = int.MinValue;

    // -------------------------------------------------------------------------------
    //  Writers
    // -------------------------------------------------------------------------------

    public static IInternalTimersSnapshotWriter GetWriterForVersion<TKey, TNamespace>(
        int version,
        InternalTimersSnapshot<TKey, TNamespace> timersSnapshot,
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer) =>
        version switch
        {
            NoVersion or 1 => throw new InvalidOperationException(
                "Since Flink 1.17 not versioned (<= Flink 1.4.0) and version 1 (< Flink 1.8.0) of"
                    + " InternalTimersSnapshotWriter is no longer supported."),
            InternalTimerServiceSerializationProxy.CurrentVersion =>
                new InternalTimersSnapshotWriterV2<TKey, TNamespace>(
                    timersSnapshot, keySerializer, namespaceSerializer),
            // guard for future
            _ => throw new InvalidOperationException(
                "Unrecognized internal timers snapshot writer version: " + version),
        };

    /// <summary>A writer for a <see cref="InternalTimersSnapshot{TKey, TNamespace}"/>.</summary>
    public interface IInternalTimersSnapshotWriter
    {
        /// <summary>Writes the timers snapshot to the output view.</summary>
        /// <param name="output">the output view to write to</param>
        void WriteTimersSnapshot(IDataOutputView output);
    }

    private sealed class InternalTimersSnapshotWriterV2<TKey, TNamespace>(
        InternalTimersSnapshot<TKey, TNamespace> timersSnapshot,
        TypeSerializer<TKey> keySerializer,
        TypeSerializer<TNamespace> namespaceSerializer) : IInternalTimersSnapshotWriter
    {
        public void WriteTimersSnapshot(IDataOutputView output)
        {
            TypeSerializerSnapshot.WriteVersionedSnapshot(output, timersSnapshot.KeySerializerSnapshot);
            TypeSerializerSnapshot.WriteVersionedSnapshot(output, timersSnapshot.NamespaceSerializerSnapshot);
            WriteTimers(timersSnapshot.EventTimeTimers, output);
            WriteTimers(timersSnapshot.ProcessingTimeTimers, output);
        }

        private void WriteTimers(
            IReadOnlyCollection<TimerHeapInternalTimer<TKey, TNamespace>> timers, IDataOutputView output)
        {
            output.WriteInt(timers.Count);
            foreach (TimerHeapInternalTimer<TKey, TNamespace> timer in timers)
            {
                keySerializer.Serialize(timer.Key, output);
                namespaceSerializer.Serialize(timer.Namespace, output);
                output.WriteLong(timer.Timestamp);
            }
        }
    }

    // -------------------------------------------------------------------------------
    //  Readers
    // -------------------------------------------------------------------------------

    public static IInternalTimersSnapshotReader GetReaderForVersion(int version) =>
        version switch
        {
            NoVersion or 1 => throw new NotSupportedException(
                "Since Flink 1.17 not versioned (<= Flink 1.4.0) and version 1 (< Flink 1.8.0) of"
                    + " InternalTimersSnapshotReader is no longer supported."),
            InternalTimerServiceSerializationProxy.CurrentVersion => new InternalTimersSnapshotReaderV2(),
            // guard for future
            _ => throw new InvalidOperationException(
                "Unrecognized internal timers snapshot writer version: " + version),
        };

    /// <summary>A reader for a <see cref="InternalTimersSnapshot{TKey, TNamespace}"/>.</summary>
    public interface IInternalTimersSnapshotReader
    {
        /// <summary>
        /// Reads a timers snapshot from the provided input view.
        ///
        /// <para>PORT NOTE: the snapshots of the serializers decide about the types of the result.</para>
        /// </summary>
        /// <param name="input">the input view</param>
        /// <returns>the read timers snapshot</returns>
        InternalTimersSnapshot ReadTimersSnapshot(IDataInputView input);
    }

    private sealed class InternalTimersSnapshotReaderV2 : IInternalTimersSnapshotReader
    {
        private static readonly MethodInfo ReadTimersSnapshotMethod =
            typeof(InternalTimersSnapshotReaderV2).GetMethod(
                nameof(ReadTimersSnapshotOfTypes), BindingFlags.NonPublic | BindingFlags.Static)!;

        public InternalTimersSnapshot ReadTimersSnapshot(IDataInputView input)
        {
            TypeSerializerSnapshot keySerializerSnapshot =
                TypeSerializerSnapshot.ReadVersionedSnapshot(input);
            TypeSerializerSnapshot namespaceSerializerSnapshot =
                TypeSerializerSnapshot.ReadVersionedSnapshot(input);
            return (InternalTimersSnapshot)ReadTimersSnapshotMethod
                .MakeGenericMethod(keySerializerSnapshot.DataType, namespaceSerializerSnapshot.DataType)
                .Invoke(
                    null,
                    BindingFlags.DoNotWrapExceptions,
                    null,
                    [keySerializerSnapshot, namespaceSerializerSnapshot, input],
                    CultureInfo.InvariantCulture)!;
        }

        private static InternalTimersSnapshot<TKey, TNamespace> ReadTimersSnapshotOfTypes<TKey, TNamespace>(
            TypeSerializerSnapshot<TKey> keySerializerSnapshot,
            TypeSerializerSnapshot<TNamespace> namespaceSerializerSnapshot,
            IDataInputView input)
        {
            TypeSerializer<TKey> keySerializer = keySerializerSnapshot.RestoreSerializer();
            TypeSerializer<TNamespace> namespaceSerializer = namespaceSerializerSnapshot.RestoreSerializer();
            TimerHeapInternalTimer<TKey, TNamespace>[] eventTimeTimers = ReadTimers();
            TimerHeapInternalTimer<TKey, TNamespace>[] processingTimeTimers = ReadTimers();
            return new InternalTimersSnapshot<TKey, TNamespace>(
                keySerializerSnapshot, namespaceSerializerSnapshot, eventTimeTimers, processingTimeTimers);

            TimerHeapInternalTimer<TKey, TNamespace>[] ReadTimers()
            {
                var timers = new TimerHeapInternalTimer<TKey, TNamespace>[input.ReadInt()];
                for (int i = 0; i < timers.Length; i++)
                {
                    TKey key = keySerializer.Deserialize(input);
                    TNamespace ns = namespaceSerializer.Deserialize(input);
                    timers[i] = new TimerHeapInternalTimer<TKey, TNamespace>(input.ReadLong(), key, ns);
                }
                return timers;
            }
        }
    }
}
