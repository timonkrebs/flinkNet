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

using FlinkNet.Runtime.Io.Network.Buffers;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>A view to consume a <see cref="ResultSubpartition"/> instance.</summary>
public interface IResultSubpartitionView
{
    /// <summary>
    /// Returns the next <see cref="IBuffer"/> instance of this queue iterator.
    ///
    /// <para>If there is currently no instance available, it will return <c>null</c>. This might happen for
    /// example when a pipelined queue producer is slower than the consumer or a spilled queue needs to read
    /// in more data.</para>
    ///
    /// <para><b>Important</b>: The consumer has to make sure that each buffer instance will eventually be
    /// recycled with <see cref="IBuffer.RecycleBuffer"/> after it has been consumed.</para>
    /// </summary>
    BufferAndBacklog? GetNextBuffer();

    void NotifyDataAvailable();

    void NotifyPriorityEvent(int priorityBufferNumber)
    {
    }

    void ReleaseAllResources();

    bool IsReleased { get; }

    void ResumeConsumption();

    void AcknowledgeAllDataProcessed();

    /// <summary>
    /// <see cref="IResultSubpartitionView"/> can decide whether the failure cause should be reported to
    /// consumer as failure (primary failure) or <see cref="ProducerFailedException"/> (secondary failure).
    /// Secondary failure can be reported only if producer (upstream task) is guaranteed to failover.
    ///
    /// <para><b>BEWARE:</b> Incorrectly reporting failure cause as primary failure, can hide the root cause
    /// of the failure from the user.</para>
    /// </summary>
    Exception? GetFailureCause();

    /// <summary>Get the availability and backlog of the view. The availability represents if the view is
    /// ready to get buffer from it. The backlog represents the number of available data buffers.</summary>
    /// <param name="isCreditAvailable">the availability of credits for this
    /// <see cref="IResultSubpartitionView"/>.</param>
    /// <returns>availability and backlog.</returns>
    AvailabilityWithBacklog GetAvailabilityAndBacklog(bool isCreditAvailable);

    int UnsynchronizedGetNumberOfQueuedBuffers();

    int GetNumberOfQueuedBuffers();

    void NotifyNewBufferSize(int newBufferSize);

    /// <summary>Returns the index of the subpartition where the next buffer locates, or -1 if there is no
    /// buffer available and the subpartition to be consumed is not determined.</summary>
    int PeekNextBufferSubpartitionId();
}

/// <summary>Availability of the <see cref="IResultSubpartitionView"/> and the backlog in the corresponding
/// <see cref="ResultSubpartition"/>.</summary>
public sealed class AvailabilityWithBacklog
{
    public AvailabilityWithBacklog(bool isAvailable, int backlog)
    {
        if (backlog < 0)
        {
            throw new ArgumentException("Backlog must be non-negative.");
        }
        IsAvailable = isAvailable;
        Backlog = backlog;
    }

    public bool IsAvailable { get; }

    public int Backlog { get; }
}
