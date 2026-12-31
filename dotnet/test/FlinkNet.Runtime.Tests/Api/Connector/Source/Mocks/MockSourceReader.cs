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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;

namespace FlinkNet.Tests.Api.Connector.Source.Mocks;

/// <summary>Controls when a <see cref="MockSourceReader"/> finishes in respect to assigned splits.</summary>
public enum WaitingForSplits
{
    WaitForInitial,
    WaitUntilAllSplitsAssigned,
    DoNotWaitForSplits,
}

/// <summary>A mock <see cref="ISourceReader{T, TSplit}"/> for unit tests.</summary>
/// <param name="waitingForSplitsBehaviour">When the reader ends.</param>
/// <param name="markIdleOnNoSplits">Whether the reader is idle when no split has a record.</param>
/// <param name="usePerSplitOutputs">Whether each split has its own output.</param>
public class MockSourceReader(
    WaitingForSplits waitingForSplitsBehaviour = WaitingForSplits.DoNotWaitForSplits,
    bool markIdleOnNoSplits = false,
    bool usePerSplitOutputs = false) : ISourceReader<int, MockSourceSplit>
{
    private SplitsAssignmentState _splitsAssignmentState = SplitsAssignmentState.NoSplitsAssigned;

    private bool _idle;

    /// <summary>Is also used by the thread of the test.</summary>
    private volatile TaskCompletionSource _available = CreateCompleted();

    private enum SplitsAssignmentState
    {
        NoSplitsAssigned,
        InitialSplitsAssigned,
        NoMoreSplits,
    }

    public bool IsStarted { get; private set; }

    public int TimesClosed { get; private set; }

    public List<MockSourceSplit> AssignedSplits { get; } = [];

    public List<ISourceEvent> ReceivedSourceEvents { get; } = [];

    public List<long> CompletedCheckpoints { get; } = [];

    public List<long> AbortedCheckpoints { get; } = [];

    public HashSet<string> PausedSplits { get; } = [];

    public virtual void Start() => IsStarted = true;

    public virtual InputStatus PollNext(IReaderOutput<int> output)
    {
        ReleaseFinishedSplits(output);

        if (waitingForSplitsBehaviour == WaitingForSplits.WaitForInitial
            && _splitsAssignmentState == SplitsAssignmentState.NoSplitsAssigned)
        {
            MarkUnavailable();
            return InputStatus.NothingAvailable;
        }

        // Find first splits with available records.
        MockSourceSplit? split = AssignedSplits.Find(
            assignedSplit => !PausedSplits.Contains(assignedSplit.SplitId) && assignedSplit.IsAvailable);

        // Read from the split with available record.
        if (split is not null)
        {
            if (_idle)
            {
                output.MarkActive();
            }
            split.TryGetNext(out int record);
            if (usePerSplitOutputs)
            {
                output.CreateOutputForSplit(split.SplitId).Collect(record);
            }
            else
            {
                output.Collect(record);
            }
            return InputStatus.MoreAvailable;
        }

        // In case no split has available record, return depending on whether all the splits has finished.
        if ((_splitsAssignmentState == SplitsAssignmentState.NoMoreSplits
                || waitingForSplitsBehaviour == WaitingForSplits.DoNotWaitForSplits)
            && AssignedSplits.TrueForAll(assignedSplit => assignedSplit.IsFinished))
        {
            return InputStatus.EndOfInput;
        }

        if (markIdleOnNoSplits)
        {
            _idle = true;
            output.MarkIdle();
        }
        MarkUnavailable();
        return InputStatus.NothingAvailable;
    }

    private void ReleaseFinishedSplits(IReaderOutput<int> output)
    {
        foreach (MockSourceSplit split in AssignedSplits.FindAll(split => split.IsFinished))
        {
            output.ReleaseOutputForSplit(split.SplitId);
            AssignedSplits.Remove(split);
            PausedSplits.Remove(split.SplitId);
        }
    }

    public virtual IList<MockSourceSplit> SnapshotState(long checkpointId) => AssignedSplits;

    public virtual Task IsAvailable() => _available.Task;

    public virtual void AddSplits(IList<MockSourceSplit> splits)
    {
        if (_splitsAssignmentState == SplitsAssignmentState.NoSplitsAssigned)
        {
            _splitsAssignmentState = SplitsAssignmentState.InitialSplitsAssigned;
        }
        AssignedSplits.AddRange(splits);
        MarkAvailable();
    }

    public virtual void PauseOrResumeSplits(
        ICollection<string> splitsToPause, ICollection<string> splitsToResume)
    {
        PausedSplits.ExceptWith(splitsToResume);
        PausedSplits.UnionWith(splitsToPause);
    }

    public virtual void NotifyNoMoreSplits()
    {
        _splitsAssignmentState = SplitsAssignmentState.NoMoreSplits;
        MarkAvailable();
    }

    public virtual void HandleSourceEvents(ISourceEvent sourceEvent) => ReceivedSourceEvents.Add(sourceEvent);

    public void NotifyCheckpointComplete(long checkpointId) => CompletedCheckpoints.Add(checkpointId);

    public void NotifyCheckpointAborted(long checkpointId) => AbortedCheckpoints.Add(checkpointId);

    public virtual void Dispose()
    {
        TimesClosed++;
        GC.SuppressFinalize(this);
    }

    private void MarkUnavailable()
    {
        if (_available.Task.IsCompleted)
        {
            _available = new TaskCompletionSource();
        }
    }

    // --------------- methods for unit tests ---------------

    public void MarkAvailable() => _available.TrySetResult();

    private static TaskCompletionSource CreateCompleted()
    {
        var available = new TaskCompletionSource();
        available.SetResult();
        return available;
    }
}
