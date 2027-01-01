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

using System.Collections.Concurrent;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>Does for a source in a <see cref="LocalJob"/> what the JobManager does: it hands the splits to
/// the readers. The events of the readers arrive in the threads of their tasks.</summary>
/// <typeparam name="TSplit">The type of the splits.</typeparam>
/// <typeparam name="TEnumChk">The type of the enumerator's state.</typeparam>
public sealed class LocalSourceCoordinator<TSplit, TEnumChk>
    : LocalJob.ICoordinator, ISplitEnumeratorContext<TSplit>
    where TSplit : ISourceSplit
{
    private readonly object _lock = new();

    private readonly LocalJob.Step _step;

    private readonly OperatorID _operatorId;

    private readonly ISimpleVersionedSerializer<TSplit> _splitSerializer;

    private readonly ISplitEnumerator<TSplit, TEnumChk> _enumerator;

    private readonly Dictionary<int, ReaderInfo> _readers = [];

    /// <summary>What was sent to each task after a checkpoint had started, and before the task had saved its
    /// state for it. A split that arrived too early would be saved twice, since the enumerator had it in its
    /// snapshot.</summary>
    private readonly SortedDictionary<long, List<IOperatorEvent>>[] _heldBackEvents;

    /// <param name="step">The step with the tasks that read the splits.</param>
    /// <param name="operatorId">The source operator of these tasks.</param>
    /// <param name="splitSerializer">Serializes the splits.</param>
    /// <param name="createEnumerator">Creates or restores the enumerator.</param>
    public LocalSourceCoordinator(
        LocalJob.Step step,
        OperatorID operatorId,
        ISimpleVersionedSerializer<TSplit> splitSerializer,
        Func<ISplitEnumeratorContext<TSplit>, ISplitEnumerator<TSplit, TEnumChk>> createEnumerator)
    {
        _step = step;
        _operatorId = operatorId;
        _splitSerializer = splitSerializer;
        _heldBackEvents =
        [
            .. Enumerable.Range(0, step.Parallelism)
                .Select(_ => new SortedDictionary<long, List<IOperatorEvent>>()),
        ];
        _enumerator = createEnumerator(this);
        step.Coordinator = this;
        _enumerator.Start();
    }

    /// <summary>The state of the enumerator in each checkpoint.</summary>
    public ConcurrentDictionary<long, TEnumChk> Checkpoints { get; } = new();

    public int CurrentParallelism => _step.Parallelism;

    public void HandleEvent(int subtask, IOperatorEvent @event)
    {
        using (Synchronized.On(_lock))
        {
            switch (@event)
            {
                case ReaderRegistrationEvent registration:
                    _readers[subtask] = new ReaderInfo(subtask, registration.Location);
                    _enumerator.AddReader(subtask);
                    break;
                case RequestSplitEvent request:
                    _enumerator.HandleSplitRequest(subtask, request.HostName);
                    break;
                case AcknowledgeCheckpointEvent acknowledgement:
                    ReleaseEvents(subtask, acknowledgement.CheckpointId);
                    break;
                default:
                    throw new NotSupportedException($"{@event}");
            }
        }
    }

    /// <summary>No split may be assigned between the snapshot of the enumerator and those of the
    /// readers.</summary>
    public void Checkpoint(long checkpointId, Action triggerTasks)
    {
        using (Synchronized.On(_lock))
        {
            Checkpoints[checkpointId] = _enumerator.SnapshotState(checkpointId);
            foreach (SortedDictionary<long, List<IOperatorEvent>> events in _heldBackEvents)
            {
                events.Add(checkpointId, []);
            }
            triggerTasks();
        }
    }

    public void EndCheckpoint(long checkpointId)
    {
        using (Synchronized.On(_lock))
        {
            for (int subtask = 0; subtask < _heldBackEvents.Length; subtask++)
            {
                ReleaseEvents(subtask, checkpointId);
            }
        }
    }

    /// <summary>Sends the events that a checkpoint has held back, unless an earlier one still does.</summary>
    private void ReleaseEvents(int subtask, long checkpointId)
    {
        SortedDictionary<long, List<IOperatorEvent>> heldBack = _heldBackEvents[subtask];
        if (!heldBack.Remove(checkpointId, out List<IOperatorEvent>? events))
        {
            return;
        }
        if (heldBack.LastOrDefault(earlier => earlier.Key < checkpointId).Value is { } earlierEvents)
        {
            earlierEvents.AddRange(events);
        }
        else
        {
            events.ForEach(@event => Deliver(subtask, @event));
        }
    }

    public ISplitEnumeratorMetricGroup GetMetricGroup() =>
        UnregisteredMetricsGroup.CreateSplitEnumeratorMetricGroup();

    public IReadOnlyDictionary<int, ReaderInfo> RegisteredReaders() => _readers;

    public void AssignSplits(SplitsAssignment<TSplit> newSplitAssignments)
    {
        foreach ((int subtask, IList<TSplit> splits) in newSplitAssignments.Assignment)
        {
            Send(subtask, new AddSplitEvent<TSplit>(splits, _splitSerializer));
        }
    }

    public void SignalNoMoreSplits(int subtask) => Send(subtask, new NoMoreSplitsEvent());

    public void SendEventToSourceReader(int subtaskId, ISourceEvent sourceEvent) =>
        Send(subtaskId, new SourceEventWrapper(sourceEvent));

    public void CallAsync<T>(Func<T> callable, Action<T?, Exception?> handler) =>
        throw new NotSupportedException();

    public void CallAsync<T>(
        Func<T> callable, Action<T?, Exception?> handler, long initialDelayMillis, long periodMillis) =>
        throw new NotSupportedException();

    public void RunInCoordinatorThread(Action runnable) => throw new NotSupportedException();

    private void Send(int subtask, IOperatorEvent @event)
    {
        if (_heldBackEvents[subtask].Count > 0)
        {
            _heldBackEvents[subtask].Values.Last().Add(@event);
        }
        else
        {
            Deliver(subtask, @event);
        }
    }

    private void Deliver(int subtask, IOperatorEvent @event)
    {
        try
        {
            _step.Tasks[subtask].DeliverOperatorEvent(_operatorId, @event);
        }
        catch (TaskNotRunningException)
        {
            // the job was cancelled
        }
    }
}
