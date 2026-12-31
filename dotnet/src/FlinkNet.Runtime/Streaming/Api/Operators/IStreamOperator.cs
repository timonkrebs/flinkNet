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
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Basic interface for stream operators. Implementers would implement one of
/// <see cref="IOneInputStreamOperator{TIn, TOut}"/> or
/// <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/> to create operators that process elements.
///
/// <para>The class <see cref="AbstractStreamOperator{TOut}"/> offers default implementation for the lifecycle
/// and properties methods.</para>
///
/// <para>Methods of <c>IStreamOperator</c> are guaranteed not to be called concurrently. Also, if using the
/// timer service, timer callbacks are also guaranteed not to be called concurrently with methods on
/// <c>IStreamOperator</c>.</para>
///
/// <para>PORT NOTE: stands in for Java's <c>StreamOperator&lt;?&gt;</c>. An operator has to implement
/// <see cref="IStreamOperator{TOut}"/>.</para>
/// </summary>
[PublicEvolving]
public interface IStreamOperator : ICheckpointListener, IKeyContext
{
    // ------------------------------------------------------------------------
    //  life cycle
    // ------------------------------------------------------------------------

    /// <summary>
    /// This method is called immediately before any elements are processed, it should contain the operator's
    /// initialization logic.
    ///
    /// <para>In case of recovery, this method needs to ensure that all recovered data is processed before
    /// passing back control, so that the order of elements is ensured during the recovery of an operator
    /// chain (operators are opened from the tail operator to the head operator).</para>
    /// </summary>
    void Open();

    /// <summary>
    /// This method is called at the end of data processing.
    ///
    /// <para>The method is expected to flush all remaining buffered data. Exceptions during this flushing of
    /// buffered data should be propagated, in order to cause the operation to be recognized as failed,
    /// because the last data items are not processed properly.</para>
    ///
    /// <para><b>After this method is called, no more records can be produced for the downstream
    /// operators.</b></para>
    ///
    /// <para><b>WARNING:</b> It is not safe to use this method to commit any transactions or other side
    /// effects! You can use this method to flush any buffered data that can later on be committed e.g. in a
    /// <see cref="ICheckpointListener.NotifyCheckpointComplete"/>.</para>
    ///
    /// <para><b>NOTE:</b> This method does not need to close any resources. You should release external
    /// resources in the <see cref="Close"/> method.</para>
    /// </summary>
    void Finish();

    /// <summary>
    /// This method is called at the very end of the operator's life, both in the case of a successful
    /// completion of the operation, and in the case of a failure and canceling.
    ///
    /// <para>This method is expected to make a thorough effort to release all resources that the operator has
    /// acquired.</para>
    ///
    /// <para><b>NOTE:</b> It can not emit any records! If you need to emit records at the end of processing,
    /// do so in the <see cref="Finish"/> method.</para>
    /// </summary>
    void Close();

    // ------------------------------------------------------------------------
    //  state snapshots
    // ------------------------------------------------------------------------

    /// <summary>
    /// This method is called when the operator should do a snapshot, before it emits its own checkpoint
    /// barrier.
    ///
    /// <para>This method is intended not for any actual state persistence, but only for emitting some data
    /// before emitting the checkpoint barrier. Operators that maintain some small transient state that is
    /// inefficient to checkpoint (especially when it would need to be checkpointed in a re-scalable way) but
    /// can simply be sent downstream before the checkpoint. An example are opportunistic pre-aggregation
    /// operators, which have small the pre-aggregation state that is frequently flushed downstream.</para>
    ///
    /// <para><b>Important:</b> This method should not be used for any actual state snapshot logic, because it
    /// will inherently be within the synchronous part of the operator's checkpoint. If heavy work is done
    /// within this method, it will affect latency and downstream checkpoint alignments.</para>
    /// </summary>
    /// <param name="checkpointId">The ID of the checkpoint.</param>
    void PrepareSnapshotPreBarrier(long checkpointId);

    /// <summary>Called to draw a state snapshot from the operator.</summary>
    /// <returns>a runnable future to the state handle that points to the snapshotted state. For synchronous
    /// implementations, the runnable might already be finished.</returns>
    OperatorSnapshotFutures SnapshotState(
        long checkpointId,
        long timestamp,
        CheckpointOptions checkpointOptions,
        ICheckpointStreamFactory storageLocation);

    /// <summary>Provides a context to initialize all state in the operator.</summary>
    void InitializeState(IStreamTaskStateInitializer streamTaskStateManager);

    // ------------------------------------------------------------------------
    //  miscellaneous
    // ------------------------------------------------------------------------

    void SetKeyContextElement1(StreamRecord record);

    void SetKeyContextElement2(StreamRecord record);

    IOperatorMetricGroup MetricGroup { get; }

    OperatorID OperatorID { get; }

    /// <summary>The OperatorAttributes of the operator. If there is no defined attribute, a default
    /// OperatorAttributes is built.</summary>
    [Experimental]
    OperatorAttributes OperatorAttributes => new OperatorAttributesBuilder().Build();
}

/// <summary>
/// Basic interface for stream operators. Implementers would implement one of
/// <see cref="IOneInputStreamOperator{TIn, TOut}"/> or
/// <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/> to create operators that process elements.
/// </summary>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[PublicEvolving]
public interface IStreamOperator<TOut> : IStreamOperator
{
}
