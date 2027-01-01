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
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Operators.Coordination;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// The <c>OperatorChain</c> contains all operators that are executed as one chain within a single
/// <see cref="StreamTask"/>.
///
/// <para>The main entry point to the chain is its main operator. It is driving the execution of the
/// <see cref="StreamTask"/>, by pulling the records from network inputs and/or source inputs and pushing
/// produced records to the remaining chained operators.</para>
///
/// <para>PORT NOTE: stands in for Java's <c>OperatorChain&lt;?, ?&gt;</c>. Sources can't be chained to the
/// inputs of another operator yet, which needs operators with more than two inputs. The records that a
/// barrier has overtaken are not part of a snapshot yet.</para>
/// </summary>
[Internal]
public abstract class OperatorChain : IBoundedMultiInput, IDisposable
{
    private readonly OperatorEventDispatcherImpl? _operatorEventDispatcher;

    /// <param name="allOperatorWrappers">All operators of the chain, from the tail to the head.</param>
    /// <param name="mainOperatorWrapper">The operator that reads the inputs of the task.</param>
    /// <param name="streamOutputs">The outputs to other tasks.</param>
    /// <param name="operatorEventDispatcher">Passes events between the operators and their
    /// coordinators.</param>
    private protected OperatorChain(
        IReadOnlyList<StreamOperatorWrapper> allOperatorWrappers,
        StreamOperatorWrapper? mainOperatorWrapper,
        IReadOnlyList<RecordWriterOutput> streamOutputs,
        OperatorEventDispatcherImpl? operatorEventDispatcher)
    {
        NumberOfOperators = allOperatorWrappers.Count;
        MainOperatorWrapper = mainOperatorWrapper;
        TailOperatorWrapper = allOperatorWrappers.Count == 0 ? null : allOperatorWrappers[0];
        LinkOperatorWrappers(allOperatorWrappers);
        StreamOutputs = streamOutputs;
        _operatorEventDispatcher = operatorEventDispatcher;
    }

    /// <summary>The first operator of the chain. It is null if the task has no operators.</summary>
    protected StreamOperatorWrapper? MainOperatorWrapper { get; }

    /// <summary>The last operator of the chain. It is null if the task has no operators.</summary>
    protected StreamOperatorWrapper? TailOperatorWrapper { get; }

    /// <summary>The outputs that send records to other tasks.</summary>
    public IReadOnlyList<RecordWriterOutput> StreamOutputs { get; }

    public int NumberOfOperators { get; }

    public bool IsClosed { get; private set; }

    public IOperatorEventDispatcher? OperatorEventDispatcher => _operatorEventDispatcher;

    public abstract bool IsTaskDeployedAsFinished { get; }

    /// <summary>Passes an event of a coordinator to its operator.</summary>
    /// <exception cref="FlinkException">If the operator doesn't handle events.</exception>
    public abstract void DispatchOperatorEvent(OperatorID @operator, IOperatorEvent @event);

    private protected void DispatchEventToHandlers(OperatorID @operator, IOperatorEvent @event) =>
        _operatorEventDispatcher!.DispatchEventToHandlers(@operator, @event);

    public abstract void PrepareSnapshotPreBarrier(long checkpointId);

    /// <summary>Ends the main operator input specified by <paramref name="inputId"/>.</summary>
    /// <param name="inputId">the input ID starts from 1 which indicates the first input.</param>
    public abstract void EndInput(int inputId);

    /// <summary>Initialize state and open all operators in the chain from <b>tail to heads</b>, contrary to
    /// <see cref="IStreamOperator.Finish"/> which happens <b>heads to tail</b> (see
    /// <see cref="FinishOperators"/>).</summary>
    public abstract void InitializeStateAndOpenOperators(
        IStreamTaskStateInitializer streamTaskStateInitializer);

    /// <summary>Finishes all operators in a chain effect way. Finishing happens from <b>heads to tail</b>
    /// operator in the chain, contrary to <see cref="IStreamOperator.Open"/> which happens <b>tail to
    /// heads</b> (see <see cref="InitializeStateAndOpenOperators"/>).</summary>
    public abstract void FinishOperators(StopMode stopMode);

    public abstract void NotifyCheckpointComplete(long checkpointId);

    public abstract void NotifyCheckpointAborted(long checkpointId);

    public abstract void NotifyCheckpointSubsumed(long checkpointId);

    /// <summary>Takes the synchronous part of the snapshots of all operators.</summary>
    /// <param name="operatorSnapshotsInProgress">Gets the snapshots, also if one of the operators
    /// fails.</param>
    /// <param name="checkpointMetaData">The checkpoint.</param>
    /// <param name="checkpointOptions">The options of the checkpoint.</param>
    /// <param name="isRunning">Whether the task is still running, so that a failure is logged.</param>
    /// <param name="storage">Where the operators write their state.</param>
    public abstract void SnapshotState(
        IDictionary<OperatorID, OperatorSnapshotFutures> operatorSnapshotsInProgress,
        CheckpointMetaData checkpointMetaData,
        CheckpointOptions checkpointOptions,
        Func<bool> isRunning,
        ICheckpointStreamFactory storage);

    /// <summary>Sends an event to all tasks that read from this one.</summary>
    public void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent = false)
    {
        foreach (RecordWriterOutput streamOutput in StreamOutputs)
        {
            streamOutput.BroadcastEvent(@event, isPriorityEvent);
        }
    }

    public void AlignedBarrierTimeout(long checkpointId)
    {
        foreach (RecordWriterOutput streamOutput in StreamOutputs)
        {
            streamOutput.AlignedBarrierTimeout(checkpointId);
        }
    }

    public void AbortCheckpoint(long checkpointId, CheckpointException cause)
    {
        foreach (RecordWriterOutput streamOutput in StreamOutputs)
        {
            streamOutput.AbortCheckpoint(checkpointId, cause);
        }
    }

    /// <summary>Execute <see cref="IStreamOperator.Close"/> of each operator in the chain of this
    /// <see cref="StreamTask"/>. Closing happens from <b>tail to head</b> operator in the chain.</summary>
    public virtual void CloseAllOperators() => IsClosed = true;

    /// <summary>Returns an enumerable which traverses all operators in forward or reverse topological
    /// order.</summary>
    protected internal IEnumerable<StreamOperatorWrapper> GetAllOperators(bool reverse = false) =>
        StreamOperatorWrapper.ReadIterator(reverse ? TailOperatorWrapper : MainOperatorWrapper, reverse);

    /// <summary>
    /// This method should be called before finishing the record emission, to make sure any data that is still
    /// buffered will be sent. It also ensures that all data sending related exceptions are recognized.
    /// </summary>
    /// <exception cref="IOException">Thrown, if the buffered data cannot be pushed into the output
    /// streams.</exception>
    public void FlushOutputs()
    {
        foreach (RecordWriterOutput streamOutput in StreamOutputs)
        {
            streamOutput.Flush();
        }
    }

    /// <summary>
    /// This method releases all resources of the record writer output. It stops the output flushing thread
    /// (if there is one) and releases all buffers currently held by the output serializers.
    ///
    /// <para>This method should never fail.</para>
    /// </summary>
    public void Dispose()
    {
        IOUtils.RunAll(StreamOutputs.Select(streamOutput => (Action)streamOutput.Close));
        GC.SuppressFinalize(this);
    }

    /// <summary>Links operator wrappers in forward topological order.</summary>
    /// <param name="allOperatorWrappers">is an operator wrapper list of reverse topological order</param>
    private static void LinkOperatorWrappers(IReadOnlyList<StreamOperatorWrapper> allOperatorWrappers)
    {
        for (int i = 1; i < allOperatorWrappers.Count; i++)
        {
            allOperatorWrappers[i - 1].Previous = allOperatorWrappers[i];
            allOperatorWrappers[i].Next = allOperatorWrappers[i - 1];
        }
    }

    private protected void SendAcknowledgeCheckpointEvent(long checkpointId)
    {
        if (_operatorEventDispatcher is null)
        {
            return;
        }

        foreach (OperatorID @operator in _operatorEventDispatcher.RegisteredOperators)
        {
            _operatorEventDispatcher
                .GetOperatorEventGateway(@operator)
                .SendEventToCoordinator(new AcknowledgeCheckpointEvent(checkpointId));
        }
    }
}

/// <summary>
/// The <see cref="OperatorChain"/> of a task whose main operator has a known type.
/// </summary>
/// <typeparam name="TOut">The type of elements that the main operator sends to the chain.</typeparam>
/// <typeparam name="TOperator">The type of the main operator.</typeparam>
[Internal]
public abstract class OperatorChain<TOut, TOperator> : OperatorChain
    where TOperator : class, IStreamOperator<TOut>
{
    private readonly int _numberOfInputs;

    /// <summary>Creates the operators that are described by the configuration of a task.</summary>
    /// <param name="containingTask">The task that runs the operators.</param>
    /// <param name="recordWriterDelegate">The writers of the outputs, in the order of
    /// <see cref="Api.Graph.StreamConfig.GetVertexNonChainedOutputs"/>.</param>
    protected OperatorChain(
        StreamTask containingTask,
        IRecordWriterDelegate<SerializationDelegate<StreamElement>> recordWriterDelegate)
        : this(new OperatorChainBuilder<TOut>(containingTask, recordWriterDelegate))
    {
    }

    private OperatorChain(OperatorChainBuilder<TOut> builder)
        : this(
            builder.AllOperatorWrappers,
            builder.StreamOutputs,
            builder.MainOperatorOutput,
            builder.MainOperatorWrapper,
            builder.OperatorEventDispatcher)
    {
        _numberOfInputs = builder.NumberOfInputs;
    }

    private protected OperatorChain(
        IReadOnlyList<StreamOperatorWrapper> allOperatorWrappers,
        IReadOnlyList<RecordWriterOutput> streamOutputs,
        IWatermarkGaugeExposingOutput<StreamRecord<TOut>> mainOperatorOutput,
        StreamOperatorWrapper? mainOperatorWrapper,
        OperatorEventDispatcherImpl? operatorEventDispatcher)
        : base(allOperatorWrappers, mainOperatorWrapper, streamOutputs, operatorEventDispatcher)
    {
        MainOperatorOutput = mainOperatorOutput;
        MainOperator = (TOperator?)mainOperatorWrapper?.StreamOperator;
    }

    /// <summary>The operator that reads the inputs of the task. It is null if the task has no
    /// operators.</summary>
    public TOperator? MainOperator { get; }

    /// <summary>Where the main operator sends its results.</summary>
    public virtual IWatermarkGaugeExposingOutput<StreamRecord<TOut>> MainOperatorOutput { get; }

    /// <summary>The input that gets the elements which arrive at the task: the main operator, unless the task
    /// had already finished in the checkpoint from which it is restored.</summary>
    /// <param name="defaultInput">The input of the main operator.</param>
    /// <typeparam name="TIn">The type of the records.</typeparam>
    public IInput<TIn> GetFinishedOnRestoreInputOrDefault<TIn>(IInput<TIn> defaultInput) =>
        IsTaskDeployedAsFinished
            ? new FinishedOnRestoreInput<TIn>(StreamOutputs, _numberOfInputs)
            : defaultInput;
}
