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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Runtime.State;

namespace FlinkNet.Streaming.Api.Checkpoint;

/// <summary>
/// This is the core interface for <i>stateful transformation functions</i>, meaning functions that maintain
/// state across individual stream records. While more lightweight interfaces exist as shortcuts for various
/// types of state, this interface offer the greatest flexibility in managing both <i>keyed state</i> and
/// <i>operator state</i>.
///
/// <para>The section "Shortcuts" illustrates the common lightweight ways to setup stateful functions
/// typically used instead of the full fledged abstraction represented by this interface.</para>
///
/// <para><b>Initialization</b></para>
///
/// <para>The <see cref="InitializeState"/> is called when the parallel instance of the transformation
/// function is created during distributed execution. The method gives access to the
/// <see cref="IFunctionInitializationContext"/> which in turn gives access to the to the
/// <see cref="IOperatorStateStore"/> and <see cref="IKeyedStateStore"/>.</para>
///
/// <para>The <c>IOperatorStateStore</c> and <c>IKeyedStateStore</c> give access to the data structures in
/// which state should be stored for Flink to transparently manage and checkpoint it, such as
/// <see cref="IValueState{T}"/> or <see cref="IListState{T}"/>.</para>
///
/// <para><b>Note:</b> The <c>IKeyedStateStore</c> can only be used when the transformation supports <i>keyed
/// state</i>, i.e., when it is applied on a keyed stream (after a <c>KeyBy(...)</c>).</para>
///
/// <para><b>Snapshot</b></para>
///
/// <para>The <see cref="SnapshotState"/> is called whenever a checkpoint takes a state snapshot of the
/// transformation function. Inside this method, functions typically make sure that the checkpointed data
/// structures (obtained in the initialization phase) are up to date for a snapshot to be taken. The given
/// snapshot context gives access to the metadata of the checkpoint.</para>
///
/// <para>In addition, functions can use this method as a hook to flush/commit/synchronize with external
/// systems.</para>
///
/// <para><b>Example</b></para>
///
/// <para>The code example below illustrates how to use this interface for a function that keeps counts of
/// events per key and per parallel partition (parallel instance of the transformation function during
/// distributed execution). The example also changes of parallelism, which affect the
/// count-per-parallel-partition by adding up the counters of partitions that get merged on scale-down. Note
/// that this is a toy example, but should illustrate the basic skeleton for a stateful function.</para>
///
/// <code><![CDATA[
/// public class MyFunction<T> : IMapFunction<T, T>, ICheckpointedFunction
/// {
///     private IReducingState<long> _countPerKey = null!;
///     private IListState<long> _countPerPartition = null!;
///
///     private long _localCount;
///
///     public void InitializeState(IFunctionInitializationContext context)
///     {
///         // get the state data structure for the per-key state
///         _countPerKey = context.KeyedStateStore!.GetReducingState(
///             new ReducingStateDescriptor<long>("perKeyCount", (a, b) => a + b));
///
///         // get the state data structure for the per-partition state
///         _countPerPartition = context.OperatorStateStore.GetListState(
///             new ListStateDescriptor<long>("perPartitionCount"));
///
///         // initialize the "local count variable" based on the operator state
///         foreach (long count in _countPerPartition.Get() ?? [])
///         {
///             _localCount += count;
///         }
///     }
///
///     public void SnapshotState(IFunctionSnapshotContext context)
///     {
///         // the keyed state is always up to date anyways
///         // just bring the per-partition state in shape
///         _countPerPartition.Clear();
///         _countPerPartition.Add(_localCount);
///     }
///
///     public T Map(T value)
///     {
///         // update the states
///         _countPerKey.Add(1);
///         _localCount++;
///
///         return value;
///     }
/// }
/// ]]></code>
///
/// <para><b>Shortcuts</b></para>
///
/// <para>There are various ways that transformation functions can use state without implementing the
/// full-fledged <c>ICheckpointedFunction</c> interface:</para>
///
/// <para>Access to keyed state is possible via the <see cref="IRuntimeContext"/>'s methods:</para>
///
/// <code><![CDATA[
/// public class CountPerKeyFunction<T> : RichMapFunction<T, T>
/// {
///     private IValueState<long> _count = null!;
///
///     public override void Open(IOpenContext context) =>
///         _count = RuntimeContext.GetState(new ValueStateDescriptor<long>("myCount"));
///
///     public override T Map(T value)
///     {
///         _count.Update(_count.Value() + 1);
///
///         return value;
///     }
/// }
/// ]]></code>
///
/// <para>PORT NOTE: Java's <c>ListCheckpointed</c>, a deprecated shortcut for operator state, is not
/// ported.</para>
/// </summary>
/// <seealso cref="IRuntimeContext"/>
[Public]
public interface ICheckpointedFunction
{
    /// <summary>This method is called when a snapshot for a checkpoint is requested. This acts as a hook to
    /// the function to ensure that all state is exposed by means previously offered through
    /// <see cref="IFunctionInitializationContext"/> when the Function was initialized, or offered now by
    /// <see cref="IFunctionSnapshotContext"/> itself.</summary>
    /// <param name="context">the context for drawing a snapshot of the operator</param>
    void SnapshotState(IFunctionSnapshotContext context);

    /// <summary>This method is called when the parallel function instance is created during distributed
    /// execution. Functions typically set up their state storing data structures in this method.</summary>
    /// <param name="context">the context for initializing the operator</param>
    void InitializeState(IFunctionInitializationContext context);
}
