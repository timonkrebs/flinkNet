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
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>A special source input implementation that immediately emit EndOfInput. It is used for sources
/// that finished on restore.</summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <param name="sourceOperator">The operator, which isn't used.</param>
/// <param name="inputIndex">The index of the input in the task.</param>
[Internal]
public class StreamTaskFinishedOnRestoreSourceInput<T>(SourceOperator<T> sourceOperator, int inputIndex)
    : StreamTaskSourceInput<T>(sourceOperator, inputIndex)
{
    private bool _emittedEndOfData;

    public override DataInputStatus EmitNext(IDataOutput<T> output)
    {
        if (_emittedEndOfData)
        {
            return DataInputStatus.EndOfInput;
        }

        _emittedEndOfData = true;
        return DataInputStatus.EndOfData;
    }

    public override Task GetAvailableFuture() => IAvailabilityProvider.Available;
}
