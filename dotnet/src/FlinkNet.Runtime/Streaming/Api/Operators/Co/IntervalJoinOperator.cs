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

using FlinkNet.Annotations;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Api.Operators.Co;

/// <summary>
/// An <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/> to execute time-bounded stream inner joins.
///
/// <para>By using a configurable lower and upper bound this operator will emit exactly those pairs (T1, T2)
/// where t2.ts ∈ [T1.ts + lowerBound, T1.ts + upperBound]. Both the lower and the upper bound can be
/// configured to be either inclusive or exclusive.</para>
///
/// <para>As soon as elements are joined they are passed to a user-defined
/// <see cref="ProcessJoinFunction{TIn1, TIn2, TOut}"/>.</para>
///
/// <para>The basic idea of this implementation is as follows: Whenever we receive an element at
/// <see cref="ProcessElement1"/> (a.k.a. the left side), we add it to the left buffer. We then check the
/// right buffer to see whether there are any elements that can be joined. If there are, they are joined and
/// passed to the aforementioned function. The same happens the other way around when receiving an element on
/// the right side.</para>
///
/// <para>Whenever a pair of elements is emitted it will be assigned the max timestamp of either of the
/// elements.</para>
///
/// <para>In order to avoid the element buffers to grow indefinitely a cleanup timer is registered per
/// element. This timer indicates when an element is not considered for joining anymore and can be removed
/// from the state.</para>
/// </summary>
/// <typeparam name="TKey">The type of the key based on which we join elements.</typeparam>
/// <typeparam name="T1">The type of the elements in the left stream.</typeparam>
/// <typeparam name="T2">The type of the elements in the right stream.</typeparam>
/// <typeparam name="TOut">The output type created by the user-defined function.</typeparam>
[Internal]
public class IntervalJoinOperator<TKey, T1, T2, TOut>
    : AbstractUdfStreamOperator<TOut, ProcessJoinFunction<T1, T2, TOut>>,
        ITwoInputStreamOperator<T1, T2, TOut>,
        ITriggerable<TKey, string>
{
    private const string LeftBufferName = "LEFT_BUFFER";
    private const string RightBufferName = "RIGHT_BUFFER";
    private const string CleanupTimerName = "CLEANUP_TIMER";
    private const string CleanupNamespaceLeft = "CLEANUP_LEFT";
    private const string CleanupNamespaceRight = "CLEANUP_RIGHT";

    private readonly long _lowerBound;
    private readonly long _upperBound;
    private readonly OutputTag<T1>? _leftLateDataOutputTag;
    private readonly OutputTag<T2>? _rightLateDataOutputTag;
    private readonly TypeSerializer<T1> _leftTypeSerializer;
    private readonly TypeSerializer<T2> _rightTypeSerializer;

    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    [NonSerialized]
    private ContextImpl _context = null!;

    [NonSerialized]
    private IInternalTimerService<string> _internalTimerService = null!;

    [NonSerialized]
    private JoinAction<T1, T2> _joinLeft = null!;

    [NonSerialized]
    private JoinAction<T2, T1> _joinRight = null!;

    /// <summary>Creates a new IntervalJoinOperator.</summary>
    /// <param name="lowerBound">The lower bound for evaluating if elements should be joined</param>
    /// <param name="upperBound">The upper bound for evaluating if elements should be joined</param>
    /// <param name="lowerBoundInclusive">Whether or not to include elements where the timestamp matches the
    /// lower bound</param>
    /// <param name="upperBoundInclusive">Whether or not to include elements where the timestamp matches the
    /// upper bound</param>
    /// <param name="leftLateDataOutputTag">The side output for elements of the left stream that are late, or
    /// null to drop them</param>
    /// <param name="rightLateDataOutputTag">The side output for elements of the right stream that are late,
    /// or null to drop them</param>
    /// <param name="leftTypeSerializer">The serializer for the elements of the left stream</param>
    /// <param name="rightTypeSerializer">The serializer for the elements of the right stream</param>
    /// <param name="udf">A user-defined <see cref="ProcessJoinFunction{TIn1, TIn2, TOut}"/> that gets called
    /// whenever two elements of T1 and T2 are joined</param>
    public IntervalJoinOperator(
        long lowerBound,
        long upperBound,
        bool lowerBoundInclusive,
        bool upperBoundInclusive,
        OutputTag<T1>? leftLateDataOutputTag,
        OutputTag<T2>? rightLateDataOutputTag,
        TypeSerializer<T1> leftTypeSerializer,
        TypeSerializer<T2> rightTypeSerializer,
        ProcessJoinFunction<T1, T2, TOut> udf)
        : base(udf)
    {
        ArgumentNullException.ThrowIfNull(leftTypeSerializer);
        ArgumentNullException.ThrowIfNull(rightTypeSerializer);
        if (lowerBound > upperBound)
        {
            throw new ArgumentException("lowerBound <= upperBound must be fulfilled", nameof(lowerBound));
        }

        // Move buffer by +1 / -1 depending on inclusiveness in order not needing
        // to check for inclusiveness later on
        _lowerBound = lowerBoundInclusive ? lowerBound : lowerBound + 1;
        _upperBound = upperBoundInclusive ? upperBound : upperBound - 1;

        _leftLateDataOutputTag = leftLateDataOutputTag;
        _rightLateDataOutputTag = rightLateDataOutputTag;
        _leftTypeSerializer = leftTypeSerializer;
        _rightTypeSerializer = rightTypeSerializer;
    }

    /// <summary>Passes an element and one of the other stream to the function.</summary>
    private delegate void JoinAction<in TThis, in TOther>(
        TThis ourValue, TOther otherValue, long ourTimestamp, long otherTimestamp);

    [VisibleForTesting]
    [field: NonSerialized]
    internal IMapState<long, IList<IntervalJoinOperator.BufferEntry<T1>>> LeftBuffer { get; private set; } =
        null!;

    [VisibleForTesting]
    [field: NonSerialized]
    internal IMapState<long, IList<IntervalJoinOperator.BufferEntry<T2>>> RightBuffer { get; private set; } =
        null!;

    public override void Open()
    {
        base.Open();

        _collector = new TimestampedCollector<TOut>(Output);
        _context = new ContextImpl(Output);
        _internalTimerService = GetInternalTimerService(CleanupTimerName, StringSerializer.Instance, this);
        _joinLeft = Join;
        _joinRight = (right, left, rightTimestamp, leftTimestamp) =>
            Join(left, right, leftTimestamp, rightTimestamp);
    }

    public override void InitializeState(IStateInitializationContext context)
    {
        base.InitializeState(context);

        LeftBuffer = context.KeyedStateStore!.GetMapState(NewDescriptor(LeftBufferName, _leftTypeSerializer));
        RightBuffer =
            context.KeyedStateStore!.GetMapState(NewDescriptor(RightBufferName, _rightTypeSerializer));
    }

    private static MapStateDescriptor<long, IList<IntervalJoinOperator.BufferEntry<T>>> NewDescriptor<T>(
        string name, TypeSerializer<T> elementSerializer) =>
        new(
            name,
            LongSerializer.Instance,
            new ListSerializer<IntervalJoinOperator.BufferEntry<T>>(
                new IntervalJoinOperator.BufferEntrySerializer<T>(elementSerializer)));

    /// <summary>Process a <see cref="StreamRecord{T}"/> from the left stream. Whenever a
    /// <see cref="StreamRecord{T}"/> arrives at the left stream, it will get added to the left buffer.
    /// Possible join candidates for that element will be looked up from the right buffer and if the pair lies
    /// within the user defined boundaries, it gets passed to the
    /// <see cref="ProcessJoinFunction{TIn1, TIn2, TOut}"/>.</summary>
    /// <param name="element">An incoming record to be joined</param>
    public void ProcessElement1(StreamRecord<T1> element) =>
        ProcessElement(
            element,
            LeftBuffer,
            RightBuffer,
            _lowerBound,
            _upperBound,
            _leftLateDataOutputTag,
            CleanupNamespaceLeft,
            _joinLeft);

    /// <summary>Process a <see cref="StreamRecord{T}"/> from the right stream. Whenever a
    /// <see cref="StreamRecord{T}"/> arrives at the right stream, it will get added to the right buffer.
    /// Possible join candidates for that element will be looked up from the left buffer and if the pair lies
    /// within the user defined boundaries, it gets passed to the
    /// <see cref="ProcessJoinFunction{TIn1, TIn2, TOut}"/>.</summary>
    /// <param name="element">An incoming record to be joined</param>
    public void ProcessElement2(StreamRecord<T2> element) =>
        ProcessElement(
            element,
            RightBuffer,
            LeftBuffer,
            -_upperBound,
            -_lowerBound,
            _rightLateDataOutputTag,
            CleanupNamespaceRight,
            _joinRight);

    private void ProcessElement<TThis, TOther>(
        StreamRecord<TThis> element,
        IMapState<long, IList<IntervalJoinOperator.BufferEntry<TThis>>> ourBuffer,
        IMapState<long, IList<IntervalJoinOperator.BufferEntry<TOther>>> otherBuffer,
        long relativeLowerBound,
        long relativeUpperBound,
        OutputTag<TThis>? lateDataOutputTag,
        string cleanupNamespace,
        JoinAction<TThis, TOther> join)
    {
        TThis ourValue = element.Value;
        long ourTimestamp = element.Timestamp;

        if (ourTimestamp == long.MinValue)
        {
            throw new FlinkException(
                "long.MinValue timestamp: Elements used in interval stream joins need to have meaningful "
                    + "timestamps.");
        }

        if (IsLate(ourTimestamp))
        {
            SideOutput(ourValue, ourTimestamp, lateDataOutputTag);
            return;
        }

        AddToBuffer(ourBuffer, ourValue, ourTimestamp);

        long lowerBound = ourTimestamp + relativeLowerBound;
        long upperBound = ourTimestamp + relativeUpperBound;
        foreach ((long timestamp, IList<IntervalJoinOperator.BufferEntry<TOther>> bucket) in
            otherBuffer.Entries())
        {
            if (timestamp < lowerBound || timestamp > upperBound)
            {
                continue;
            }

            // An enumerator of the interface would have to be allocated for each bucket.
            for (int i = 0; i < bucket.Count; i++)
            {
                join(ourValue, bucket[i].Element, ourTimestamp, timestamp);
            }
        }

        long cleanupTime = relativeUpperBound > 0 ? upperBound : ourTimestamp;
        _internalTimerService.RegisterEventTimeTimer(cleanupNamespace, cleanupTime);
    }

    private bool IsLate(long timestamp) => timestamp < _internalTimerService.CurrentWatermark();

    /// <summary>Write skipped late arriving element to SideOutput.</summary>
    protected virtual void SideOutput<T>(T value, long timestamp, OutputTag<T>? lateDataOutputTag)
    {
        if (lateDataOutputTag is not null)
        {
            Output.Collect(lateDataOutputTag, new StreamRecord<T>(value, timestamp));
        }
    }

    private void Join(T1 left, T2 right, long leftTimestamp, long rightTimestamp)
    {
        long resultTimestamp = Math.Max(leftTimestamp, rightTimestamp);

        _collector.SetAbsoluteTimestamp(resultTimestamp);
        _context.UpdateTimestamps(leftTimestamp, rightTimestamp, resultTimestamp);

        UserFunction.ProcessElement(left, right, _context, _collector);
    }

    private static void AddToBuffer<T>(
        IMapState<long, IList<IntervalJoinOperator.BufferEntry<T>>> buffer, T value, long timestamp)
    {
        IList<IntervalJoinOperator.BufferEntry<T>> elemsInBucket = buffer.Get(timestamp) ?? [];
        elemsInBucket.Add(new IntervalJoinOperator.BufferEntry<T>(value, false));
        buffer.Put(timestamp, elemsInBucket);
    }

    public void OnEventTime(IInternalTimer<TKey, string> timer)
    {
        long timerTimestamp = timer.Timestamp;
        switch (timer.Namespace)
        {
            case CleanupNamespaceLeft:
                Remove(LeftBuffer, _upperBound <= 0 ? timerTimestamp : timerTimestamp - _upperBound);
                break;
            case CleanupNamespaceRight:
                Remove(RightBuffer, _lowerBound <= 0 ? timerTimestamp + _lowerBound : timerTimestamp);
                break;
            default:
                throw new FlinkRuntimeException("Invalid namespace " + timer.Namespace);
        }
    }

    private static void Remove<T>(
        IMapState<long, IList<IntervalJoinOperator.BufferEntry<T>>> buffer, long timestamp)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace("Removing the elements of type {Type} @ {Timestamp}", typeof(T), timestamp);
        }

        buffer.Remove(timestamp);
    }

    public void OnProcessingTime(IInternalTimer<TKey, string> timer)
    {
        // do nothing.
    }

    /// <summary>
    /// The context that is available during an invocation of
    /// <see cref="ProcessJoinFunction{TIn1, TIn2, TOut}.ProcessElement"/>.
    ///
    /// <para>It gives access to the timestamps of the left element in the joined pair, the right one, and
    /// that of the joined pair. In addition, this context allows to emit elements on a side output.</para>
    /// </summary>
    private sealed class ContextImpl(IOutput output) : ProcessJoinFunction<T1, T2, TOut>.Context
    {
        private long _resultTimestamp = long.MinValue;

        private long _leftTimestamp = long.MinValue;

        private long _rightTimestamp = long.MinValue;

        public void UpdateTimestamps(long left, long right, long result)
        {
            _leftTimestamp = left;
            _rightTimestamp = right;
            _resultTimestamp = result;
        }

        public override long LeftTimestamp => _leftTimestamp;

        public override long RightTimestamp => _rightTimestamp;

        public override long Timestamp => _resultTimestamp;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value)
        {
            ArgumentNullException.ThrowIfNull(outputTag);
            output.Collect(outputTag, new StreamRecord<TSide>(value, Timestamp));
        }
    }
}

/// <summary>The nested classes of Java's <c>IntervalJoinOperator</c>, which don't depend on the types of the
/// operator.</summary>
[Internal]
public static class IntervalJoinOperator
{
    /// <summary>A container for elements put in the left/write buffer. This will contain the element itself
    /// along with a flag indicating if it has been joined or not.</summary>
    /// <param name="Element">The element.</param>
    /// <param name="HasBeenJoined">Whether it has been joined.</param>
    /// <typeparam name="T">The type of the element.</typeparam>
    [Internal]
    [VisibleForTesting]
    public record BufferEntry<T>(T Element, bool HasBeenJoined);

    /// <summary>A <see cref="TypeSerializer{T}"/> for the <see cref="BufferEntry{T}"/>.</summary>
    /// <typeparam name="T">The type of the element.</typeparam>
    [Internal]
    [VisibleForTesting]
    public class BufferEntrySerializer<T> : TypeSerializer<BufferEntry<T>>
    {
        internal TypeSerializer<T> ElementSerializer { get; }

        public BufferEntrySerializer(TypeSerializer<T> elementSerializer)
        {
            ArgumentNullException.ThrowIfNull(elementSerializer);
            ElementSerializer = elementSerializer;
        }

        public override bool IsImmutableType => true;

        public override TypeSerializer<BufferEntry<T>> Duplicate() =>
            new BufferEntrySerializer<T>(ElementSerializer.Duplicate());

        public override BufferEntry<T> CreateInstance() => null!;

        public override BufferEntry<T> Copy(BufferEntry<T> from) => new(from.Element, from.HasBeenJoined);

        public override BufferEntry<T> Copy(BufferEntry<T> from, BufferEntry<T> reuse) => Copy(from);

        public override int Length => -1;

        public override void Serialize(BufferEntry<T> record, IDataOutputView target)
        {
            target.WriteBoolean(record.HasBeenJoined);
            ElementSerializer.Serialize(record.Element, target);
        }

        public override BufferEntry<T> Deserialize(IDataInputView source)
        {
            bool hasBeenJoined = source.ReadBoolean();
            T element = ElementSerializer.Deserialize(source);
            return new BufferEntry<T>(element, hasBeenJoined);
        }

        public override BufferEntry<T> Deserialize(BufferEntry<T> reuse, IDataInputView source) =>
            Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target)
        {
            target.WriteBoolean(source.ReadBoolean());
            ElementSerializer.Copy(source, target);
        }

        public override bool Equals(object? obj) =>
            ReferenceEquals(this, obj)
                || (obj is not null && GetType() == obj.GetType()
                    && ElementSerializer.Equals(((BufferEntrySerializer<T>)obj).ElementSerializer));

        public override int GetHashCode() => ElementSerializer.GetHashCode();

        public override TypeSerializerSnapshot<BufferEntry<T>> SnapshotConfiguration() =>
            new BufferEntrySerializerSnapshot<T>(this);
    }

    /// <summary>A <see cref="TypeSerializerSnapshot{T}"/> for
    /// <see cref="BufferEntrySerializer{T}"/>.</summary>
    /// <typeparam name="T">The type of the element.</typeparam>
    public sealed class BufferEntrySerializerSnapshot<T>
        : CompositeTypeSerializerSnapshot<BufferEntry<T>, BufferEntrySerializer<T>>
    {
        private const int Version = 2;

        public BufferEntrySerializerSnapshot()
        {
        }

        internal BufferEntrySerializerSnapshot(BufferEntrySerializer<T> serializerInstance)
            : base(serializerInstance)
        {
        }

        protected override int CurrentOuterSnapshotVersion => Version;

        protected override TypeSerializer[] GetNestedSerializers(BufferEntrySerializer<T> outerSerializer) =>
            [outerSerializer.ElementSerializer];

        protected override BufferEntrySerializer<T> CreateOuterSerializerWithNestedSerializers(
            TypeSerializer[] nestedSerializers) =>
            new((TypeSerializer<T>)nestedSerializers[0]);
    }
}
