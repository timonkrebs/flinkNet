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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Api.Serialization;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Io;

using ElementDeserializer =
    SpillingAdaptiveSpanningRecordDeserializer<IDeserializationDelegate<StreamElement>>;
using Watermark = FlinkNet.Streaming.Api.Watermarks.Watermark;

/// <summary>
/// Implementation of <see cref="IStreamTaskInput{T}"/> that wraps an input from network taken from
/// <see cref="CheckpointedInputGate"/>.
///
/// <para>This internally uses a <see cref="StatusWatermarkValve"/> to keep track of <see cref="Watermark"/>
/// and <see cref="WatermarkStatus"/> events, and forwards them to event subscribers once the
/// <see cref="StatusWatermarkValve"/> determines the <see cref="Watermark"/> from all inputs has advanced, or
/// that a <see cref="WatermarkStatus"/> needs to be propagated downstream to denote a status change.</para>
///
/// <para>PORT NOTE: Java's <c>StreamTaskNetworkInputFactory</c> chooses another input if an unaligned
/// checkpoint is restored with a different parallelism. It follows with that kind of recovery.</para>
/// </summary>
/// <param name="checkpointedInputGate">The gate that the records come from.</param>
/// <param name="inputSerializer">Reads the records.</param>
/// <param name="tmpDirectories">The directories for records that are too large for the memory.</param>
/// <param name="statusWatermarkValve">Combines the watermarks of the channels.</param>
/// <param name="inputIndex">The index of this input.</param>
/// <param name="canEmitBatchOfRecords">Whether to go on with the next record right away, before the task
/// looks for other work.</param>
[Internal]
public sealed class StreamTaskNetworkInput<T>(
    CheckpointedInputGate checkpointedInputGate,
    TypeSerializer<T> inputSerializer,
    IReadOnlyList<string> tmpDirectories,
    StatusWatermarkValve statusWatermarkValve,
    int inputIndex,
    Func<bool> canEmitBatchOfRecords)
    : AbstractStreamTaskNetworkInput<T, ElementDeserializer>(
        checkpointedInputGate,
        inputSerializer,
        statusWatermarkValve,
        inputIndex,
        CreateRecordDeserializers(checkpointedInputGate, [.. tmpDirectories]),
        canEmitBatchOfRecords)
{
    /// <summary>Initialize one deserializer per input channel.</summary>
    private static Dictionary<InputChannelInfo, ElementDeserializer> CreateRecordDeserializers(
        CheckpointedInputGate checkpointedInputGate, string[] tmpDirectories) =>
        checkpointedInputGate.GetChannelInfos().ToDictionary(
            channelInfo => channelInfo, _ => new ElementDeserializer(tmpDirectories));

    public override Task PrepareSnapshot(IChannelStateWriter channelStateWriter, long checkpointId)
    {
        foreach ((InputChannelInfo channelInfo, ElementDeserializer deserializer) in RecordDeserializers)
        {
            IEnumerator<IBuffer> unconsumedBuffer;
            try
            {
                unconsumedBuffer = deserializer.GetUnconsumedBuffer();
            }
            catch (IOException e)
            {
                throw new CheckpointException(CheckpointFailureReason.IoException, e);
            }

            channelStateWriter.AddInputData(
                checkpointId, channelInfo, IChannelStateWriter.SequenceNumberUnknown, unconsumedBuffer);
        }

        return CheckpointedInputGate.GetAllBarriersReceivedFuture(checkpointId);
    }

    public override void Dispose() =>
        IOUtils.RunAll([() => base.Dispose(), CheckpointedInputGate.Dispose]);
}
