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
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.Watermarks;
using FlinkNet.Api.Connector.Source.Lib.Util;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Util;

namespace FlinkNet.Api.Connector.Source.Lib;

/// <summary>
/// A data source that produces a sequence of numbers (<c>long</c>s). This source is useful for testing and
/// for cases that just need a stream of N events of any kind.
///
/// <para>The source splits the sequence into as many parallel sub-sequences as there are parallel source
/// readers. Each sub-sequence will be produced in order. Consequently, if the parallelism is limited to one,
/// this will produce one sequence in order.</para>
///
/// <para>This source is always bounded. For very long sequences (for example over the entire domain of
/// <c>long</c> values), users may want to consider executing the application in a streaming manner, because,
/// despite the fact that the produced stream is bounded, the end bound is pretty far away.</para>
/// </summary>
[Public]
public class NumberSequenceSource
    : ISource<
        long,
        NumberSequenceSource.NumberSequenceSplit,
        ICollection<NumberSequenceSource.NumberSequenceSplit>>,
        IResultTypeQueryable<long>
{
    /// <summary>
    /// Creates a new source that produces parallel sequences covering the range <paramref name="from"/> to
    /// <paramref name="to"/> (both boundaries are inclusive).
    /// </summary>
    public NumberSequenceSource(long from, long to)
    {
        CheckRange(from, to);
        From = from;
        To = to;
    }

    /// <summary>The starting number in the sequence, inclusive.</summary>
    public long From { get; }

    /// <summary>The end number in the sequence, inclusive.</summary>
    public long To { get; }

    // ------------------------------------------------------------------------
    //  source methods
    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public virtual TypeInformation<long> ProducedType => BasicTypeInfo.LongTypeInfo;

    /// <inheritdoc/>
    public virtual Boundedness Boundedness => Boundedness.Bounded;

    /// <inheritdoc/>
    public virtual ISourceReader<long, NumberSequenceSplit> CreateReader(
        ISourceReaderContext readerContext) =>
        new IteratorSourceReader<long, NumberSequenceIterator, NumberSequenceSplit>(readerContext);

    /// <inheritdoc/>
    public virtual ISplitEnumerator<NumberSequenceSplit, ICollection<NumberSequenceSplit>> CreateEnumerator(
        ISplitEnumeratorContext<NumberSequenceSplit> enumContext) =>
        new IteratorSourceEnumerator<NumberSequenceSplit>(
            enumContext, SplitNumberRange(From, To, enumContext.CurrentParallelism));

    /// <inheritdoc/>
    public virtual ISplitEnumerator<NumberSequenceSplit, ICollection<NumberSequenceSplit>> RestoreEnumerator(
        ISplitEnumeratorContext<NumberSequenceSplit> enumContext,
        ICollection<NumberSequenceSplit> checkpoint) =>
        new IteratorSourceEnumerator<NumberSequenceSplit>(enumContext, checkpoint);

    /// <inheritdoc/>
    public virtual ISimpleVersionedSerializer<NumberSequenceSplit> GetSplitSerializer() =>
        new SplitSerializer();

    /// <inheritdoc/>
    public virtual ISimpleVersionedSerializer<ICollection<NumberSequenceSplit>>
        GetEnumeratorCheckpointSerializer() =>
        new CheckpointSerializer();

    /// <inheritdoc/>
    public virtual IReadOnlySet<IWatermarkDeclaration> DeclareWatermarks() =>
        new HashSet<IWatermarkDeclaration>();

    protected virtual IList<NumberSequenceSplit> SplitNumberRange(long from, long to, int numSplits)
    {
        var splits = new List<NumberSequenceSplit>();
        foreach (NumberSequenceIterator sequence in new NumberSequenceIterator(from, to).Split(numSplits))
        {
            if (sequence.HasNext)
            {
                string splitId = (splits.Count + 1).ToString(CultureInfo.InvariantCulture);
                splits.Add(new NumberSequenceSplit(splitId, sequence.From, sequence.To));
            }
        }
        return splits;
    }

    private static void CheckRange(long from, long to)
    {
        if (from > to)
        {
            throw new ArgumentException("'from' must be <= 'to'");
        }
    }

    // ------------------------------------------------------------------------
    //  splits & checkpoint
    // ------------------------------------------------------------------------

    /// <summary>A split of the source, representing a number sub-sequence.</summary>
    public class NumberSequenceSplit : IIteratorSourceSplit<long, NumberSequenceIterator>
    {
        public NumberSequenceSplit(string splitId, long from, long to)
        {
            CheckRange(from, to);
            ArgumentNullException.ThrowIfNull(splitId);
            SplitId = splitId;
            From = from;
            To = to;
        }

        /// <inheritdoc/>
        public string SplitId { get; }

        public long From { get; }

        public long To { get; }

        /// <inheritdoc/>
        public virtual NumberSequenceIterator GetIterator() => new(From, To);

        /// <inheritdoc/>
        public virtual IIteratorSourceSplit<long, NumberSequenceIterator>? GetUpdatedSplitForIterator(
            NumberSequenceIterator iterator) =>
            iterator.HasNext ? new NumberSequenceSplit(SplitId, iterator.From, iterator.To) : null;

        public override string ToString() =>
            string.Create(CultureInfo.InvariantCulture, $"NumberSequenceSplit [{From}, {To}] ({SplitId})");
    }

    private sealed class SplitSerializer : ISimpleVersionedSerializer<NumberSequenceSplit>
    {
        private const int CurrentVersion = 1;

        public int Version => CurrentVersion;

        public byte[] Serialize(NumberSequenceSplit split)
        {
            if (split.GetType() != typeof(NumberSequenceSplit))
            {
                throw new ArgumentException("cannot serialize subclasses");
            }

            // We will serialize 2 longs (16 bytes) plus the UTF representation of the string (2 + length)
            var output = new DataOutputSerializer(split.SplitId.Length + 18);
            SerializeV1(output, split);
            return output.GetCopyOfBuffer();
        }

        public NumberSequenceSplit Deserialize(int version, byte[] serialized)
        {
            CheckVersion(version, CurrentVersion);
            return DeserializeV1(new DataInputDeserializer(serialized));
        }

        internal static void CheckVersion(int version, int currentVersion)
        {
            if (version != currentVersion)
            {
                throw new IOException($"Unrecognized version: {version}");
            }
        }

        internal static void SerializeV1(IDataOutputView output, NumberSequenceSplit split)
        {
            output.WriteUTF(split.SplitId);
            output.WriteLong(split.From);
            output.WriteLong(split.To);
        }

        internal static NumberSequenceSplit DeserializeV1(IDataInputView input) =>
            new(input.ReadUTF(), input.ReadLong(), input.ReadLong());
    }

    private sealed class CheckpointSerializer : ISimpleVersionedSerializer<ICollection<NumberSequenceSplit>>
    {
        private const int CurrentVersion = 1;

        public int Version => CurrentVersion;

        public byte[] Serialize(ICollection<NumberSequenceSplit> checkpoint)
        {
            // Each split needs 2 longs (16 bytes) plus the UTF representation of the string (2 + length).
            // Assuming at most 4 digit split IDs, 22 bytes per split avoids any intermediate array resizing.
            // Plus four bytes for the length field.
            var output = new DataOutputSerializer((checkpoint.Count * 22) + 4);
            output.WriteInt(checkpoint.Count);
            foreach (NumberSequenceSplit split in checkpoint)
            {
                SplitSerializer.SerializeV1(output, split);
            }
            return output.GetCopyOfBuffer();
        }

        public ICollection<NumberSequenceSplit> Deserialize(int version, byte[] serialized)
        {
            SplitSerializer.CheckVersion(version, CurrentVersion);
            var input = new DataInputDeserializer(serialized);
            var result = new NumberSequenceSplit[input.ReadInt()];
            for (int i = 0; i < result.Length; i++)
            {
                result[i] = SplitSerializer.DeserializeV1(input);
            }
            return result;
        }
    }
}
