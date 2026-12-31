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
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Api;

/// <summary>Implementation of <see cref="ITimerService"/> that uses a
/// <see cref="IInternalTimerService{TNamespace}"/>.</summary>
[Internal]
public class SimpleTimerService(IInternalTimerService<VoidNamespace> internalTimerService) : ITimerService
{
    /// <inheritdoc/>
    public long CurrentProcessingTime() => internalTimerService.CurrentProcessingTime();

    /// <inheritdoc/>
    public long CurrentWatermark() => internalTimerService.CurrentWatermark();

    /// <inheritdoc/>
    public void RegisterProcessingTimeTimer(long time) =>
        internalTimerService.RegisterProcessingTimeTimer(VoidNamespace.Instance, time);

    /// <inheritdoc/>
    public void RegisterEventTimeTimer(long time) =>
        internalTimerService.RegisterEventTimeTimer(VoidNamespace.Instance, time);

    /// <inheritdoc/>
    public void DeleteProcessingTimeTimer(long time) =>
        internalTimerService.DeleteProcessingTimeTimer(VoidNamespace.Instance, time);

    /// <inheritdoc/>
    public void DeleteEventTimeTimer(long time) =>
        internalTimerService.DeleteEventTimeTimer(VoidNamespace.Instance, time);
}
