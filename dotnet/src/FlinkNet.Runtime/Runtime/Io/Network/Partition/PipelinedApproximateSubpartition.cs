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
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>A pipelined in-memory only subpartition, which allows to reconnect after failure. Only one view
/// is allowed at a time to read the subpartition.</summary>
public class PipelinedApproximateSubpartition : PipelinedSubpartition
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(PipelinedApproximateSubpartition));

    internal PipelinedApproximateSubpartition(
        int index, int receiverExclusiveBuffersPerChannel, int startingBufferSize, ResultPartition parent)
        : base(index, receiverExclusiveBuffersPerChannel, startingBufferSize, parent)
    {
    }

    public override bool IsSupportChannelStateRecover => false;

    /// <summary>Whether the beginning of the data has to be removed up to the first complete
    /// record.</summary>
    [VisibleForTesting]
    internal bool IsPartialBufferCleanupRequired { get; set; }

    /// <summary>To simplify the view releasing threading model, the view is released only before creating a
    /// new view.</summary>
    public override PipelinedSubpartitionView CreateReadView(IBufferAvailabilityListener availabilityListener)
    {
        using (Synchronized.On(Buffers))
        {
            CheckNotReleased();

            ReleaseView();

            LogCreationOfReadView();

            var readView = new PipelinedApproximateSubpartitionView(this, availabilityListener);
            ReadView = readView;
            return readView;
        }
    }

    private protected override IBuffer BuildSliceBuffer(BufferConsumerWithPartialRecordLength buffer)
    {
        if (IsPartialBufferCleanupRequired)
        {
            IsPartialBufferCleanupRequired = !buffer.CleanupPartialRecord();
        }

        return buffer.Build();
    }

    private void ReleaseView()
    {
        if (ReadView is not null)
        {
            // upon reconnecting, two network threads may require the same view to release
            Log.LogDebug(
                "Releasing view of subpartition {Subpartition} of {Partition}.",
                SubpartitionIndex,
                Parent.PartitionId);

            ReadView.ReleaseAllResources();
            ReadView = null;

            IsPartialBufferCleanupRequired = true;
            IsBlocked = false;
            SequenceNumber = 0;
        }
    }
}
