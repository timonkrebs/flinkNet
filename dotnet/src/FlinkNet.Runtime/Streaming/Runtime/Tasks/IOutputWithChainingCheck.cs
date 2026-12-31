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
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>This is a wrapper for outputs to check whether the collected record has been emitted to a
/// downstream subtask or to a chained operator.</summary>
/// <typeparam name="T">The type of the elements that can be emitted.</typeparam>
[Internal]
public interface IOutputWithChainingCheck<in T> : IWatermarkGaugeExposingOutput<T>
{
    /// <returns>true if the collected record has been emitted to a downstream subtask. Otherwise,
    /// false.</returns>
    bool CollectAndCheckIfChained(T record);

    /// <returns>true if the collected record has been emitted to a downstream subtask. Otherwise,
    /// false.</returns>
    bool CollectAndCheckIfChained<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record);
}
