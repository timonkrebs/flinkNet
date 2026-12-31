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
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// Input reader for a task with one input.
///
/// <para>PORT NOTE: the input that Java replaces after the recovery of a rescaled unaligned checkpoint
/// follows with that kind of recovery.</para>
/// </summary>
/// <param name="input">The input to read.</param>
/// <param name="output">Processes the elements.</param>
/// <param name="endOfInputAware">Gets to know when all data has been read.</param>
/// <typeparam name="TIn">The type of the record that can be read with this record reader.</typeparam>
[Internal]
public sealed class StreamOneInputProcessor<TIn>(
    IStreamTaskInput<TIn> input, IDataOutput<TIn> output, IBoundedMultiInput endOfInputAware)
    : IStreamInputProcessor
{
    private IDataOutput<TIn> _output = output;

    public Task GetAvailableFuture() => input.GetAvailableFuture();

    public DataInputStatus ProcessInput()
    {
        DataInputStatus status = input.EmitNext(_output);
        if (status == DataInputStatus.EndOfData)
        {
            endOfInputAware.EndInput(input.InputIndex + 1);
            _output = new FinishedDataOutput<TIn>();
        }
        else if (status == DataInputStatus.EndOfRecovery)
        {
            return DataInputStatus.MoreAvailable;
        }

        return status;
    }

    public Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId) =>
        input.PrepareSnapshot(channelStateWriter, checkpointId);

    public void Dispose() => input.Dispose();
}
