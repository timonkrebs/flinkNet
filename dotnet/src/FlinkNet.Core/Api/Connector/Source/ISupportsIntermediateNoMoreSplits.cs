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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// A decorative interface of <see cref="ISplitEnumeratorContext{TSplit}"/> which allows to handle
/// intermediate NoMoreSplits.
///
/// <para>The context must implement this interface if it needs to deal with NoMoreSplits events in cases of a
/// subtask can have multiple child sources, e.g. hybrid source.</para>
/// </summary>
[Internal]
public interface ISupportsIntermediateNoMoreSplits
{
    /// <summary>
    /// Signals a subtask that it will not receive a split for the current source, but it will receive splits
    /// for the next sources. A common scenario is a hybrid source. This indicates that the task has not truly
    /// finished reading.
    /// </summary>
    /// <param name="subtask">The index of the operator's parallel subtask that shall be signaled it will
    /// receive splits later.</param>
    void SignalIntermediateNoMoreSplits(int subtask);
}
