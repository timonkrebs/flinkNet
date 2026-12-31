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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Interface for one-input operators that need to be notified about the logical/semantical end of input.
///
/// <para><b>NOTE:</b> Classes should not implement both <see cref="IBoundedOneInput"/> and
/// <see cref="IBoundedMultiInput"/> at the same time!</para>
/// </summary>
/// <seealso cref="IBoundedMultiInput"/>
/// <seealso cref="IStreamOperator.Finish"/>
[PublicEvolving]
public interface IBoundedOneInput
{
    /// <summary>
    /// It is notified that no more data will arrive from the input.
    ///
    /// <para>Stateful operators need to be aware that a restart with rescaling may occur after receiving this
    /// notification. A changed source split assignment may imply that the same subtask of this operator that
    /// received endInput, has its state after endInput snapshotted, and will receive new data after restart.
    /// Hence, the state should not contain any finalization that would make it impossible to process new
    /// data.</para>
    ///
    /// <para><b>WARNING:</b> It is not safe to use this method to commit any transactions or other side
    /// effects! You can use this method to flush any buffered data that can later on be committed e.g. in a
    /// <see cref="ICheckpointListener.NotifyCheckpointComplete"/>.</para>
    ///
    /// <para><b>NOTE:</b> Given it is semantically very similar to the <see cref="IStreamOperator.Finish"/>
    /// method. It might be dropped in favour of the other method at some point in time.</para>
    /// </summary>
    void EndInput();
}
