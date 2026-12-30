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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// BufferConsumer with partial record length if a record is spanning over buffers.
///
/// <para>The <see cref="PartialRecordLength"/> is the length of bytes to skip in order to start with a
/// complete record, from position index 0 of the underlying memory segment. It is used in approximate local
/// recovery to find the start position of a complete record on a BufferConsumer, so called <c>partial record
/// clean-up</c>.</para>
///
/// <para>Partial records happen if a record can not fit into one buffer, then the remaining part of the same
/// record is put into the next buffer. Hence partial records only exist at the beginning of a buffer. Partial
/// record clean-up is needed in the mode of approximate local recovery. If a record is spanning over multiple
/// buffers, and the first (several) buffers have got lost due to the failure of the receiver task, the
/// remaining data belonging to the same record in transition should be cleaned up.</para>
/// </summary>
/// <param name="bufferConsumer">The consumer</param>
/// <param name="partialRecordLength">0 if the buffer starts with a complete record. If it is positive, the
/// buffer starts with a partial record of this length. If it is negative, the length is undefined.</param>
public sealed class BufferConsumerWithPartialRecordLength(
    BufferConsumer bufferConsumer, int partialRecordLength)
{
    public BufferConsumer BufferConsumer { get; } =
        bufferConsumer ?? throw new ArgumentNullException(nameof(bufferConsumer));

    public int PartialRecordLength { get; } = partialRecordLength;

    public IBuffer Build() => BufferConsumer.Build();

    /// <summary>Skips the rest of a record whose beginning is in an earlier buffer.</summary>
    /// <returns>false if the whole buffer belongs to such a record, so the clean-up has to continue with the
    /// next buffer</returns>
    public bool CleanupPartialRecord()
    {
        if (PartialRecordLength < 0)
        {
            throw new InvalidOperationException(
                "Approximate local recovery does not yet work with unaligned checkpoint!");
        }

        // partial record can happen only at the beginning of a buffer, because a buffer can end with either a
        // full record or full buffer after each write and read. Partial records occur only when a
        // bufferBuilder ends with a full buffer but not a full record (a record spanning multiple buffers).
        if (PartialRecordLength == 0 || !BufferConsumer.IsStartOfDataBuffer)
        {
            return true;
        }

        // partial data is appendAndCommit before bufferConsumer is created, so we do not have the case that
        // data is written but not visible.
        if (PartialRecordLength > BufferConsumer.BufferSize)
        {
            throw new InvalidOperationException("Partial record length beyond max buffer capacity!");
        }

        BufferConsumer.Skip(PartialRecordLength);

        // If the partial record ends within the buffer, the cleanup is successful. Otherwise, there are two
        // cases:
        // 1) a long record spanning multiple buffers: the cleanup is not successful, return an empty buffer
        // 2) the partial record ends at the end of the buffer (full record, full buffer): the cleanup is not
        //    successful either, return an empty buffer. The next buffer will start with a full record, and
        // the    cleanup will be successful in the next call.
        return PartialRecordLength < BufferConsumer.BufferSize;
    }
}
