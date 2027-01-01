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
using FlinkNet.Core.Io;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Api.Connector.Source.Lib.Util;

/// <summary>
/// An <see cref="ISourceReader{T, TSplit}"/> that returns the values of an iterator, supplied via an
/// <see cref="IIteratorSourceSplit{TElement, TIterator}"/>.
///
/// <para>The split is also responsible for taking the current iterator and turning it back into a split for
/// checkpointing.</para>
/// </summary>
/// <typeparam name="TElement">The type of the elements returned by the iterator.</typeparam>
/// <typeparam name="TOut">The type of events returned by the reader.</typeparam>
/// <typeparam name="TIterator">The type of the iterator that produces the events. This type exists to make
/// the conversion between iterator and split type safe.</typeparam>
/// <typeparam name="TSplit">The concrete type of the split that creates and converts the iterator that
/// produces this reader's elements.</typeparam>
[Public]
public abstract class IteratorSourceReaderBase<TElement, TOut, TIterator, TSplit>
    : ISourceReader<TOut, TSplit>
    where TIterator : class, IEnumerator<TElement>
    where TSplit : IIteratorSourceSplit<TElement, TIterator>
{
    // The context for this reader, to communicate with the enumerator.
    private readonly ISourceReaderContext _context;

    // The remaining splits that were assigned but not yet processed.
    private readonly Queue<TSplit> _remainingSplits = new();

    private bool _noMoreSplits;

    protected IteratorSourceReaderBase(ISourceReaderContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        _context = context;
    }

    /// <summary>The availability. This reader is available as soon as a split is assigned.</summary>
    protected TaskCompletionSource Availability { get; set; } = new();

    /// <summary>The iterator producing data. Non-null after a split has been assigned. This is null or
    /// non-null always together with <see cref="CurrentSplit"/>.</summary>
    protected TIterator? Iterator { get; set; }

    /// <summary>The split whose data we return. Non-null after a split has been assigned. This is null or
    /// non-null always together with <see cref="Iterator"/>.</summary>
    protected TSplit? CurrentSplit { get; set; }

    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public virtual void Start()
    {
        // request a split if we don't have one
        if (_remainingSplits.Count == 0)
        {
            _context.SendSplitRequest();
        }
        Start(_context);
    }

    protected virtual void Start(ISourceReaderContext context)
    {
    }

    /// <inheritdoc/>
    public virtual InputStatus PollNext(IReaderOutput<TOut> output)
    {
        if (Iterator is not null)
        {
            if (Iterator.MoveNext())
            {
                output.Collect(Convert(Iterator.Current));
                return InputStatus.MoreAvailable;
            }
            FinishSplit();
        }

        InputStatus inputStatus = TryMoveToNextSplit();

        // PORT NOTE: a split without elements is skipped. In Java, it is a NoSuchElementException.
        if (inputStatus == InputStatus.MoreAvailable && Iterator!.MoveNext())
        {
            output.Collect(Convert(Iterator.Current));
        }
        return inputStatus;
    }

    protected abstract TOut Convert(TElement value);

    protected virtual void FinishSplit()
    {
        Iterator?.Dispose();
        Iterator = null;
        CurrentSplit = default;

        // request another split if no other is left
        // we do this only here in the FinishSplit part to avoid requesting a split
        // whenever the reader is polled and doesn't currently have a split
        if (_remainingSplits.Count == 0 && !_noMoreSplits)
        {
            _context.SendSplitRequest();
        }
    }

    protected virtual InputStatus TryMoveToNextSplit()
    {
        if (_remainingSplits.TryDequeue(out TSplit? split))
        {
            CurrentSplit = split;
            Iterator = split.GetIterator();
            return InputStatus.MoreAvailable;
        }
        else if (_noMoreSplits)
        {
            return InputStatus.EndOfInput;
        }
        else
        {
            // ensure we are not called in a loop by resetting the availability
            if (Availability.Task.IsCompleted)
            {
                Availability = new TaskCompletionSource();
            }
            return InputStatus.NothingAvailable;
        }
    }

    /// <inheritdoc/>
    public virtual Task IsAvailable() => Availability.Task;

    /// <inheritdoc/>
    public virtual void AddSplits(IList<TSplit> splits)
    {
        foreach (TSplit split in splits)
        {
            _remainingSplits.Enqueue(split);
        }
        SetAvailable();
    }

    /// <inheritdoc/>
    public virtual void NotifyNoMoreSplits()
    {
        _noMoreSplits = true;
        SetAvailable();
    }

    /// <summary>Set availability so that <see cref="PollNext"/> is actually called.</summary>
    private void SetAvailable()
    {
        using (Interruption.Delay())
        {
            Availability.TrySetResult();
        }
    }

    /// <inheritdoc/>
    public virtual IList<TSplit> SnapshotState(long checkpointId)
    {
        var allSplits = new List<TSplit>(1 + _remainingSplits.Count);
        if (Iterator is not null && CurrentSplit!.GetUpdatedSplitForIterator(Iterator) is { } inProgressSplit)
        {
            allSplits.Add((TSplit)inProgressSplit);
        }
        allSplits.AddRange(_remainingSplits);
        return allSplits;
    }

    /// <inheritdoc/>
    public virtual void HandleSourceEvents(ISourceEvent sourceEvent)
    {
    }

    /// <inheritdoc/>
    [PublicEvolving]
    public virtual void PauseOrResumeSplits(
        ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
        throw new NotSupportedException(ISourceReader<TOut, TSplit>.PausingNotSupported);

    /// <inheritdoc/>
    public virtual void NotifyCheckpointComplete(long checkpointId)
    {
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointAborted(long checkpointId)
    {
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases the resources of this reader.</summary>
    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            Iterator?.Dispose();
        }
    }
}
