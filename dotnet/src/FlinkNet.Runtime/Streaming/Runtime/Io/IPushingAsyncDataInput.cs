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
using FlinkNet.Runtime.Io;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>The variant of <see cref="IPullingAsyncDataInput{T}"/> that is defined for handling both network
/// input and source input in a unified way via <see cref="EmitNext"/> instead of returning null via
/// <see cref="IPullingAsyncDataInput{T}.PollNext"/>.</summary>
[Internal]
public interface IPushingAsyncDataInput<T> : IAvailabilityProvider
{
    /// <summary>
    /// Pushes elements to the output from current data input, and returns the input status to indicate
    /// whether there are more available data in current input.
    ///
    /// <para>This method should be non blocking.</para>
    /// </summary>
    DataInputStatus EmitNext(IDataOutput<T> output);
}
