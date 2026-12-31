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

using FlinkNet.Streaming.Runtime.Tasks;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// The <see cref="ITimerService"/> of an operator without a key, which can only query the time.
///
/// <para>PORT NOTE: Java repeats this code in the contexts of <c>ProcessOperator</c> and
/// <c>CoProcessOperator</c>.</para>
/// </summary>
/// <param name="processingTimeService">Returns the processing time.</param>
internal sealed class NonKeyedTimerService(IProcessingTimeService processingTimeService) : ITimerService
{
    /// <summary>The last watermark. The operator listens to this itself because it doesn't have an
    /// <see cref="IInternalTimerService{TNamespace}"/>.</summary>
    public long Watermark { get; set; } = long.MinValue;

    public long CurrentProcessingTime() => processingTimeService.GetCurrentProcessingTime();

    public long CurrentWatermark() => Watermark;

    public void RegisterProcessingTimeTimer(long time) =>
        throw new NotSupportedException(ITimerService.UnsupportedRegisterTimerMsg);

    public void RegisterEventTimeTimer(long time) =>
        throw new NotSupportedException(ITimerService.UnsupportedRegisterTimerMsg);

    public void DeleteProcessingTimeTimer(long time) =>
        throw new NotSupportedException(ITimerService.UnsupportedDeleteTimerMsg);

    public void DeleteEventTimeTimer(long time) =>
        throw new NotSupportedException(ITimerService.UnsupportedDeleteTimerMsg);
}
