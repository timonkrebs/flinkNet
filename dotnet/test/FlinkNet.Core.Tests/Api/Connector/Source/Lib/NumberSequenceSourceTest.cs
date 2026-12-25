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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using FlinkNet.Core.Io;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Lib;

using NumberSequenceSplit = NumberSequenceSource.NumberSequenceSplit;

/// <summary>Tests for the <see cref="NumberSequenceSource"/>.</summary>
public class NumberSequenceSourceTest
{
    [Fact]
    public void TestReaderCheckpoints()
    {
        const long from = 177;
        const long mid = 333;
        const long to = 563;
        const long elementsPerCycle = (to - from) / 3;

        var output = new TestingReaderOutput<long>();

        ISourceReader<long, NumberSequenceSplit> reader = CreateReader();
        reader.AddSplits(
            [new NumberSequenceSplit("split-1", from, mid), new NumberSequenceSplit("split-2", mid + 1, to)]);

        long remainingInCycle = elementsPerCycle;
        while (reader.PollNext(output) != InputStatus.EndOfInput)
        {
            if (--remainingInCycle <= 0)
            {
                remainingInCycle = elementsPerCycle;
                // checkpoint
                IList<NumberSequenceSplit> splits = reader.SnapshotState(1L);

                // re-create and restore
                reader = CreateReader();
                if (splits.Count == 0)
                {
                    reader.NotifyNoMoreSplits();
                }
                else
                {
                    reader.AddSplits(splits);
                }
            }
        }

        Assert.Equal(
            Enumerable.Range((int)from, (int)(to - from + 1)).Select(i => (long)i), output.EmittedRecords);
    }

    // the arguments passed in the source constructor matter only to the enumerator
    private static ISourceReader<long, NumberSequenceSplit> CreateReader() =>
        new NumberSequenceSource(0L, 0L).CreateReader(new TestingReaderContext());

    // ------------------------------------------------------------------------
    //  not in Java
    // ------------------------------------------------------------------------

    [Fact]
    public void TestProperties()
    {
        var source = new NumberSequenceSource(-1, 5);

        Assert.Equal(-1, source.From);
        Assert.Equal(5, source.To);
        Assert.Equal(Boundedness.Bounded, source.Boundedness);
        Assert.Equal(BasicTypeInfo.LongTypeInfo, source.ProducedType);
        Assert.Empty(source.DeclareWatermarks());
        Assert.Throws<ArgumentException>(() => new NumberSequenceSource(1, 0));
    }

    [Fact]
    public void TestEnumerator()
    {
        var context = new TestingSplitEnumeratorContext<NumberSequenceSplit>(3);
        using ISplitEnumerator<NumberSequenceSplit, ICollection<NumberSequenceSplit>> enumerator =
            new NumberSequenceSource(1, 7).CreateEnumerator(context);
        enumerator.Start();
        enumerator.AddReader(0);
        Assert.Empty(context.AssignedSplits);
        Assert.Equal(3, context.NumUnassignedSplits);

        enumerator.HandleSplitRequest(2, null);
        enumerator.HandleSplitRequest(0, "localhost");
        ICollection<NumberSequenceSplit> checkpoint = enumerator.SnapshotState(1);
        enumerator.HandleSplitRequest(2, null);
        Assert.Equal(0, context.NumUnassignedSplits);
        enumerator.HandleSplitRequest(0, null);

        Assert.Equal(["[1, 3] (1)", "[6, 7] (3)"], Texts(context.AssignedSplits[2]));
        Assert.Equal(["[4, 5] (2)"], Texts(context.AssignedSplits[0]));
        Assert.Equal([0], context.SubtasksWithoutMoreSplits);

        // a split that is assigned later stays in the checkpoint
        Assert.Equal(["[6, 7] (3)"], Texts(checkpoint));

        enumerator.AddSplitsBack(context.AssignedSplits[2], 2);
        Assert.Equal(["[1, 3] (1)", "[6, 7] (3)"], Texts(enumerator.SnapshotState(2)));
    }

    [Fact]
    public void TestRestoreEnumerator()
    {
        var context = new TestingSplitEnumeratorContext<NumberSequenceSplit>(3);
        using ISplitEnumerator<NumberSequenceSplit, ICollection<NumberSequenceSplit>> enumerator =
            new NumberSequenceSource(1, 7).RestoreEnumerator(context, [new NumberSequenceSplit("2", 5, 6)]);

        enumerator.HandleSplitRequest(1, null);
        enumerator.HandleSplitRequest(1, null);

        Assert.Equal(["[5, 6] (2)"], Texts(context.AssignedSplits[1]));
        Assert.Equal([1], context.SubtasksWithoutMoreSplits);
    }

    [Theory]
    [InlineData(1, 2, "[1, 1] (1)", "[2, 2] (2)")]
    [InlineData(
        long.MaxValue - 1,
        long.MaxValue,
        "[9223372036854775806, 9223372036854775806] (1)",
        "[9223372036854775807, 9223372036854775807] (2)")]
    public void TestFewerNumbersThanReaders(long from, long to, params string[] expected)
    {
        var context = new TestingSplitEnumeratorContext<NumberSequenceSplit>(4);
        using ISplitEnumerator<NumberSequenceSplit, ICollection<NumberSequenceSplit>> enumerator =
            new NumberSequenceSource(from, to).CreateEnumerator(context);

        Assert.Equal(expected, Texts(enumerator.SnapshotState(1)));
    }

    [Fact]
    public void TestReadUpToMaxValue()
    {
        using ISourceReader<long, NumberSequenceSplit> reader = CreateReader();
        reader.AddSplits([new NumberSequenceSplit("1", long.MaxValue - 1, long.MaxValue)]);
        reader.NotifyNoMoreSplits();

        var output = new TestingReaderOutput<long>();
        while (reader.PollNext(output) != InputStatus.EndOfInput)
        {
            Assert.InRange(output.EmittedRecords.Count, 1, 2);
        }

        Assert.Equal([long.MaxValue - 1, long.MaxValue], output.EmittedRecords);
    }

    [Fact]
    public void TestCheckpointAfterLastNumberOfSplit()
    {
        using ISourceReader<long, NumberSequenceSplit> reader = CreateReader();
        reader.AddSplits([new NumberSequenceSplit("1", 1, 2), new NumberSequenceSplit("2", 3, 4)]);
        var output = new TestingReaderOutput<long>();

        reader.PollNext(output);
        Assert.Equal(["[2, 2] (1)", "[3, 4] (2)"], Texts(reader.SnapshotState(1)));
        reader.PollNext(output);
        Assert.Equal(["[3, 4] (2)"], Texts(reader.SnapshotState(2)));
        Assert.Equal([1, 2], output.EmittedRecords);
    }

    [Fact]
    public void TestSplitSerializer()
    {
        ISimpleVersionedSerializer<NumberSequenceSplit> serializer =
            new NumberSequenceSource(0, 0).GetSplitSerializer();

        byte[] bytes = serializer.Serialize(new NumberSequenceSplit("ab", -2, 258));

        Assert.Equal(1, serializer.Version);
        Assert.Equal("00026162FFFFFFFFFFFFFFFE0000000000000102", System.Convert.ToHexString(bytes));
        Assert.Equal("[-2, 258] (ab)", Text(serializer.Deserialize(1, bytes)));
        Assert.Throws<IOException>(() => serializer.Deserialize(2, bytes));
        Assert.Throws<ArgumentException>(() => serializer.Serialize(new CustomSplit()));
    }

    [Fact]
    public void TestCheckpointSerializer()
    {
        ISimpleVersionedSerializer<ICollection<NumberSequenceSplit>> serializer =
            new NumberSequenceSource(0, 0).GetEnumeratorCheckpointSerializer();

        byte[] bytes =
            serializer.Serialize([new NumberSequenceSplit("a", 1, 2), new NumberSequenceSplit("b", 3, 4)]);

        Assert.Equal(1, serializer.Version);
        Assert.Equal(
            "00000002" // two splits
                + "00016100000000000000010000000000000002"
                + "00016200000000000000030000000000000004",
            System.Convert.ToHexString(bytes));
        Assert.Equal(["[1, 2] (a)", "[3, 4] (b)"], Texts(serializer.Deserialize(1, bytes)));
        Assert.Empty(serializer.Deserialize(1, serializer.Serialize([])));
        Assert.Throws<IOException>(() => serializer.Deserialize(2, bytes));
    }

    [Fact]
    public void TestInvalidSplit()
    {
        Assert.Throws<ArgumentException>(() => new NumberSequenceSplit("a", 1, 0));
        Assert.Throws<ArgumentNullException>(() => new NumberSequenceSplit(null!, 0, 1));
    }

    [Fact]
    public void TestTextDoesNotDependOnCulture()
    {
        CultureInfo culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("sv-SE");

            Assert.Equal(
                "NumberSequenceSplit [-1, 1234567] (a)",
                new NumberSequenceSplit("a", -1, 1234567).ToString());
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    private static IEnumerable<string> Texts(IEnumerable<NumberSequenceSplit> splits) => splits.Select(Text);

    private static string Text(NumberSequenceSplit split) =>
        FormattableString.Invariant($"[{split.From}, {split.To}] ({split.SplitId})");

    private sealed class CustomSplit() : NumberSequenceSplit("a", 0, 1);
}
