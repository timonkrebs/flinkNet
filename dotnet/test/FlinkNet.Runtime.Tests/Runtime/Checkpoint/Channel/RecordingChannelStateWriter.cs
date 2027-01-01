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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Tests.Runtime.Checkpoint.Channel;

/// <summary>A simple <see cref="IChannelStateWriter"/> used to write unit tests. It performs basic checks of
/// the contract and records the buffers that it gets.</summary>
public sealed class RecordingChannelStateWriter : IChannelStateWriter
{
    private readonly List<(InputChannelInfo Channel, IBuffer Buffer)> _addedInput = [];
    private readonly Dictionary<ResultSubpartitionInfo, List<IBuffer>> _addedOutput = [];

    public long LastStartedCheckpointId { get; private set; } = -1;

    /// <summary>All buffers of input channels, in the order in which they were added.</summary>
    public IEnumerable<IBuffer> AddedInput => _addedInput.Select(added => added.Buffer);

    /// <summary>The recorded buffers of an input channel.</summary>
    public IReadOnlyList<IBuffer> GetAddedInput(InputChannelInfo info) =>
        [.. _addedInput.Where(added => added.Channel == info).Select(added => added.Buffer)];

    /// <summary>The recorded buffers of a subpartition.</summary>
    public IReadOnlyList<IBuffer> GetAddedOutput(ResultSubpartitionInfo info) =>
        _addedOutput.GetValueOrDefault(info, []);

    public void Reset()
    {
        LastStartedCheckpointId = -1;
        foreach (IBuffer buffer in AddedInput.Concat(_addedOutput.Values.SelectMany(buffers => buffers)))
        {
            buffer.RecycleBuffer();
        }
        _addedInput.Clear();
        _addedOutput.Clear();
    }

    public void Start(long checkpointId, CheckpointOptions checkpointOptions)
    {
        if (checkpointId <= LastStartedCheckpointId)
        {
            throw new InvalidOperationException($"Already started {LastStartedCheckpointId}");
        }
        LastStartedCheckpointId = checkpointId;
    }

    public void AddInputData(
        long checkpointId, InputChannelInfo info, int startSeqNum, IEnumerator<IBuffer> data)
    {
        CheckCheckpointId(checkpointId);
        using (data)
        {
            while (data.MoveNext())
            {
                _addedInput.Add((info, data.Current));
            }
        }
    }

    public void AddOutputData(
        long checkpointId, ResultSubpartitionInfo info, int startSeqNum, params IBuffer[] data)
    {
        CheckCheckpointId(checkpointId);
        foreach (IBuffer buffer in data)
        {
            Add(_addedOutput, info, buffer);
        }
    }

    public void AddOutputDataFuture(
        long checkpointId, ResultSubpartitionInfo info, int startSeqNum, Task<IReadOnlyList<IBuffer>> data) =>
        CheckCheckpointId(checkpointId);

    public void FinishInput(long checkpointId) => CheckCheckpointId(checkpointId);

    public void FinishOutput(long checkpointId) => CheckCheckpointId(checkpointId);

    public void Abort(long checkpointId, Exception cause, bool cleanup) => CheckCheckpointId(checkpointId);

    public void Dispose()
    {
    }

    private static void Add<TKey>(Dictionary<TKey, List<IBuffer>> buffers, TKey key, IBuffer buffer)
        where TKey : notnull
    {
        if (!buffers.TryGetValue(key, out List<IBuffer>? list))
        {
            buffers.Add(key, list = []);
        }
        list.Add(buffer);
    }

    private void CheckCheckpointId(long checkpointId)
    {
        if (checkpointId != LastStartedCheckpointId)
        {
            throw new InvalidOperationException(
                $"Need to have recently called Start with {checkpointId} but currently started checkpoint "
                    + $"id is {LastStartedCheckpointId}");
        }
    }
}
