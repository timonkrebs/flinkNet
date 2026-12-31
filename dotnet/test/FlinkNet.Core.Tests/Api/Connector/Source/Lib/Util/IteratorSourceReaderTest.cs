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

using System.Collections;
using FlinkNet.Api.Connector.Source.Lib.Util;
using FlinkNet.Core.Io;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source.Lib.Util;

/// <summary>Tests for the <see cref="IteratorSourceReader{TElement, TIterator, TSplit}"/>. Java has no test
/// class for it.</summary>
public class IteratorSourceReaderTest
{
    private readonly TestingReaderContext _context = new();
    private readonly TestingReaderOutput<string> _output = new();
    private readonly IteratorSourceReader<string, ListIterator, ListSplit> _reader;

    public IteratorSourceReaderTest()
    {
        _reader = new IteratorSourceReader<string, ListIterator, ListSplit>(_context);
    }

    [Fact]
    public void TestRequestSplitAtStart()
    {
        _reader.Start();

        Assert.Equal(1, _context.NumSplitRequests);
    }

    [Fact]
    public void TestDoNotRequestSplitAfterRestore()
    {
        _reader.AddSplits([new ListSplit("a")]);

        _reader.Start();

        Assert.Equal(0, _context.NumSplitRequests);
    }

    [Fact]
    public void TestAvailability()
    {
        Task available = _reader.IsAvailable();
        Assert.False(available.IsCompleted);
        Assert.Equal(InputStatus.NothingAvailable, _reader.PollNext(_output));
        Assert.Same(available, _reader.IsAvailable());

        _reader.AddSplits([new ListSplit("a")]);
        Assert.True(available.IsCompletedSuccessfully);
        Assert.Equal(InputStatus.MoreAvailable, _reader.PollNext(_output));
        Assert.True(_reader.IsAvailable().IsCompletedSuccessfully);

        // the split is finished
        Assert.Equal(InputStatus.NothingAvailable, _reader.PollNext(_output));
        available = _reader.IsAvailable();
        Assert.False(available.IsCompleted);

        _reader.NotifyNoMoreSplits();
        Assert.True(available.IsCompletedSuccessfully);
        Assert.Equal(InputStatus.EndOfInput, _reader.PollNext(_output));
        Assert.Equal(["a"], _output.EmittedRecords);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestInterruptionDoesNotReachThreadThatChangesAvailability(bool noMoreSplits)
    {
        Task available = _reader.IsAvailable();

        TestInterruption.WhileItWaitsForContinuations(
            available,
            noMoreSplits ? _reader.NotifyNoMoreSplits : () => _reader.AddSplits([new ListSplit("a")]));

        Assert.True(available.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestRequestSplitWhenLastOneIsFinished()
    {
        _reader.AddSplits([new ListSplit("a"), new ListSplit("b")]);

        Assert.Equal(InputStatus.MoreAvailable, _reader.PollNext(_output));
        Assert.Equal(InputStatus.MoreAvailable, _reader.PollNext(_output));
        Assert.Equal(0, _context.NumSplitRequests);
        Assert.Equal(InputStatus.NothingAvailable, _reader.PollNext(_output));
        Assert.Equal(1, _context.NumSplitRequests);

        // the request is not repeated
        Assert.Equal(InputStatus.NothingAvailable, _reader.PollNext(_output));
        Assert.Equal(1, _context.NumSplitRequests);
        Assert.Equal(["a", "b"], _output.EmittedRecords);
    }

    [Fact]
    public void TestDoNotRequestSplitIfThereAreNoMore()
    {
        _reader.AddSplits([new ListSplit("a")]);
        _reader.NotifyNoMoreSplits();

        Assert.Equal(InputStatus.MoreAvailable, _reader.PollNext(_output));
        Assert.Equal(InputStatus.EndOfInput, _reader.PollNext(_output));
        Assert.Equal(0, _context.NumSplitRequests);
    }

    [Fact]
    public void TestSplitWithoutElements()
    {
        _reader.AddSplits([new ListSplit(), new ListSplit("a"), new ListSplit()]);
        _reader.NotifyNoMoreSplits();

        for (int i = 0; i < 3; i++)
        {
            Assert.Equal(InputStatus.MoreAvailable, _reader.PollNext(_output));
        }

        Assert.Equal(InputStatus.EndOfInput, _reader.PollNext(_output));
        Assert.Equal(["a"], _output.EmittedRecords);
    }

    [Fact]
    public void TestSnapshot()
    {
        Assert.Empty(_reader.SnapshotState(1));

        _reader.AddSplits([new ListSplit("a", "b"), new ListSplit("c")]);
        Assert.Equal([["a", "b"], ["c"]], Snapshot());

        _reader.PollNext(_output);
        Assert.Equal([["b"], ["c"]], Snapshot());

        // the snapshot does not change what is read next
        Assert.Equal([["b"], ["c"]], Snapshot());
        _reader.PollNext(_output);
        Assert.Equal(["a", "b"], _output.EmittedRecords);

        // all elements of the current split have been read
        Assert.Equal([["c"]], Snapshot());
        _reader.PollNext(_output);
        Assert.Empty(Snapshot());
        Assert.Equal(["a", "b", "c"], _output.EmittedRecords);
    }

    [Fact]
    public void TestDisposeOfIterators()
    {
        ListSplit first = new("a"), second = new("b");
        _reader.AddSplits([first, second]);

        _reader.PollNext(_output);
        Assert.False(first.Iterator!.IsDisposed);
        _reader.PollNext(_output);
        Assert.True(first.Iterator.IsDisposed);
        Assert.False(second.Iterator!.IsDisposed);

        _reader.Dispose();
        Assert.True(second.Iterator.IsDisposed);
    }

    [Fact]
    public void TestNullContext() =>
        Assert.Throws<ArgumentNullException>(
            () => new IteratorSourceReader<string, ListIterator, ListSplit>(null!));

    [Fact]
    public void TestPausingSplitsIsNotSupported() =>
        Assert.Throws<NotSupportedException>(() => _reader.PauseOrResumeSplits(["id"], []));

    private IEnumerable<string[]> Snapshot() => _reader.SnapshotState(1).Select(split => split.Elements);

    private sealed class ListSplit(params string[] elements) : IIteratorSourceSplit<string, ListIterator>
    {
        public string SplitId => "id";

        public string[] Elements => elements;

        public ListIterator? Iterator { get; private set; }

        public ListIterator GetIterator() => Iterator = new ListIterator(elements);

        public IIteratorSourceSplit<string, ListIterator>? GetUpdatedSplitForIterator(
            ListIterator iterator) =>
            iterator.Position < elements.Length ? new ListSplit(elements[iterator.Position..]) : null;
    }

    private sealed class ListIterator(string[] elements) : IEnumerator<string>
    {
        // the number of elements that have been returned
        public int Position { get; private set; }

        public bool IsDisposed { get; private set; }

        public string Current => elements[Position - 1];

        object IEnumerator.Current => Current;

        public bool MoveNext()
        {
            if (Position == elements.Length)
            {
                return false;
            }
            Position++;
            return true;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() => IsDisposed = true;
    }
}
