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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Fs;
using FlinkNet.Metrics;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>This is the interface through which stream task expose a
/// <see cref="IStreamOperatorStateContext"/> to their operators. Operators, in turn, can use the context to
/// initialize everything connected to their state, such as backends or a timer service manager.</summary>
public interface IStreamTaskStateInitializer
{
    /// <summary>
    /// Returns the <see cref="IStreamOperatorStateContext"/> for a stream operator that runs in the stream
    /// task that owns this manager.
    ///
    /// <para>PORT NOTE: Java also takes the <see cref="IKeyContext"/> of the operator, whose current key is
    /// set before a timer is called. The timers of the port set it directly in the state backend, so they
    /// don't box the keys.</para>
    /// </summary>
    /// <param name="operatorID">the id of the operator for which the context is created.</param>
    /// <param name="operatorClassName">the classname of the operator instance for which the context is
    /// created.</param>
    /// <param name="processingTimeService">calls the timers of the operator.</param>
    /// <param name="keySerializer">the key-serializer for the operator. Can be null.</param>
    /// <param name="streamTaskCloseableRegistry">the closeable registry to which created closeable objects
    /// will be registered.</param>
    /// <param name="metricGroup">the parent metric group for all statebackend metrics</param>
    /// <param name="managedMemoryFraction">the managed memory fraction of the operator for state
    /// backend</param>
    /// <param name="isUsingCustomRawKeyedState">flag indicating whether or not the operator is writing custom
    /// raw keyed state.</param>
    /// <returns>a context from which the given operator can initialize everything related to state.</returns>
    /// <exception cref="FlinkNet.Util.FlinkException">when something went wrong while creating the
    /// context.</exception>
    IStreamOperatorStateContext StreamOperatorStateContext(
        OperatorID operatorID,
        string operatorClassName,
        IProcessingTimeService processingTimeService,
        TypeSerializer? keySerializer,
        CloseableRegistry streamTaskCloseableRegistry,
        IMetricGroup metricGroup,
        double managedMemoryFraction,
        bool isUsingCustomRawKeyedState);
}
