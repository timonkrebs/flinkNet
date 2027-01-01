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

using System.Diagnostics;
using FlinkNet.Annotations;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.Io.Checkpointing;

namespace FlinkNet.Streaming.Runtime.WatermarkStatuses;

/// <summary>
/// A <c>StatusWatermarkValve</c> embodies the logic of how <see cref="Watermark"/> and
/// <see cref="WatermarkStatus"/> are propagated to downstream outputs, given a set of one or multiple
/// subpartitions that continuously receive them. Usages of this class need to define the number of
/// subpartitions that the valve needs to handle, as well as provide a implementation of
/// <see cref="IDataOutput"/>, which is called by the valve only when it determines a new watermark or
/// watermark status can be propagated.
///
/// <para>PORT NOTE: Java has a second class <c>HeapPriorityQueue</c> for the valve, so that its JIT compiler
/// can still inline the methods of the elements in the queues of a state backend. The port uses the same
/// queue for both.</para>
/// </summary>
[Internal]
public class StatusWatermarkValve
{
    // ------------------------------------------------------------------------
    //  Runtime state for watermark & watermark status output determination
    // ------------------------------------------------------------------------

    /// <summary>The current status of all subpartitions. Changes as watermarks and watermark statuses are fed
    /// into the valve.</summary>
    private readonly Dictionary<int, SubpartitionStatus>[] _subpartitionStatuses;

    /// <summary>The index of the subpartition consumed by an input channel, if the channel consumes only one
    /// subpartition.</summary>
    private readonly int[] _subpartitionIndexes;

    /// <summary>A heap-based priority queue to help find the minimum watermark.</summary>
    private readonly HeapPriorityQueue<SubpartitionStatus> _alignedSubpartitionStatuses;

    /// <summary>Whether there are multiple subpartitions transmitted through the same input
    /// channel.</summary>
    private readonly bool _isInputChannelShared;

    /// <summary>The last watermark emitted from the valve.</summary>
    private long _lastOutputWatermark = long.MinValue;

    /// <summary>The last watermark status emitted from the valve.</summary>
    private WatermarkStatus _lastOutputWatermarkStatus = WatermarkStatus.Active;

    /// <summary>Returns a new <c>StatusWatermarkValve</c>.</summary>
    /// <param name="numInputChannels">the number of input channels that this valve will need to
    /// handle</param>
    [VisibleForTesting]
    public StatusWatermarkValve(int numInputChannels)
        : this([.. Enumerable.Repeat(new ResultSubpartitionIndexSet(0), numInputChannels)])
    {
    }

    /// <summary>Returns a new <c>StatusWatermarkValve</c> for the channels of a gate.</summary>
    public StatusWatermarkValve(CheckpointedInputGate inputGate)
        : this(
        [
            .. Enumerable.Range(0, inputGate.NumberOfInputChannels)
                .Select(channel => inputGate.GetChannel(channel).ConsumedSubpartitionIndexSet),
        ])
    {
    }

    public StatusWatermarkValve(ResultSubpartitionIndexSet[] subpartitionIndexSets)
    {
        _alignedSubpartitionStatuses = new HeapPriorityQueue<SubpartitionStatus>(
            PriorityComparator.ForPriorityComparableObjects<SubpartitionStatus>(),
            subpartitionIndexSets.Sum(subpartitionIndexSet => subpartitionIndexSet.Size));
        _subpartitionStatuses = new Dictionary<int, SubpartitionStatus>[subpartitionIndexSets.Length];
        _subpartitionIndexes = new int[subpartitionIndexSets.Length];
        for (int channel = 0; channel < subpartitionIndexSets.Length; channel++)
        {
            int[] indexes = [.. subpartitionIndexSets[channel].Values];
            _subpartitionStatuses[channel] =
                indexes.ToDictionary(index => index, _ => new SubpartitionStatus());
            _subpartitionIndexes[channel] = indexes.Length == 1 ? indexes[0] : -1;
            foreach (SubpartitionStatus subpartitionStatus in _subpartitionStatuses[channel].Values)
            {
                MarkWatermarkAligned(subpartitionStatus);
            }
        }

        _isInputChannelShared = Array.Exists(subpartitionIndexSets, indexSet => indexSet.Size > 1);
    }

    /// <summary>
    /// Feed a <see cref="Watermark"/> into the valve. If the input triggers the valve to output a new
    /// Watermark, <see cref="IDataOutput.EmitWatermark(Watermark)"/> will be called to process the new
    /// Watermark.
    /// </summary>
    /// <param name="watermark">the watermark to feed to the valve</param>
    /// <param name="channelIndex">the index of the channel that the fed watermark belongs to (index starting
    /// from 0)</param>
    /// <param name="output">The output for a new watermark.</param>
    public void InputWatermark(Watermark watermark, int channelIndex, IDataOutput output)
    {
        int subpartitionIndex = watermark is InternalWatermark internalWatermark
            ? internalWatermark.SubpartitionIndex
            : _subpartitionIndexes[channelIndex];
        SubpartitionStatus subpartitionStatus = _subpartitionStatuses[channelIndex][subpartitionIndex];

        // ignore the input watermark if its subpartition, or all subpartitions are idle (i.e. overall the
        // valve is idle).
        if (_lastOutputWatermarkStatus.IsActive && subpartitionStatus.WatermarkStatus.IsActive)
        {
            long watermarkMillis = watermark.Timestamp;

            // if the input watermark's value is less than the last received watermark for its subpartition,
            // ignore it also.
            if (watermarkMillis > subpartitionStatus.Watermark)
            {
                subpartitionStatus.Watermark = watermarkMillis;

                if (subpartitionStatus.IsWatermarkAligned)
                {
                    // its position in the priority queue depends on the watermark
                    _alignedSubpartitionStatuses.AdjustModifiedElement(subpartitionStatus);
                }
                else if (watermarkMillis >= _lastOutputWatermark)
                {
                    // previously unaligned subpartitions are now aligned if its watermark has caught up
                    MarkWatermarkAligned(subpartitionStatus);
                }

                // now, attempt to find a new min watermark across all aligned subpartitions
                FindAndOutputNewMinWatermarkAcrossAlignedSubpartitions(output);
            }
        }
    }

    /// <summary>
    /// Feed a <see cref="WatermarkStatus"/> into the valve. This may trigger the valve to output either a new
    /// Watermark Status, for which <see cref="IDataOutput.EmitWatermarkStatus(WatermarkStatus)"/> will be
    /// called, or a new Watermark, for which <see cref="IDataOutput.EmitWatermark(Watermark)"/> will be
    /// called.
    /// </summary>
    /// <param name="watermarkStatus">the watermark status to feed to the valve</param>
    /// <param name="channelIndex">the index of the channel that the fed watermark status belongs to (index
    /// starting from 0)</param>
    /// <param name="output">The output for a new status or watermark.</param>
    public void InputWatermarkStatus(WatermarkStatus watermarkStatus, int channelIndex, IDataOutput output)
    {
        // Shared input channel is only enabled in batch jobs, which do not have watermark status events. So
        // we do not need to map channelIndex into subpartitionStatusIndex for now, like what is done on
        // Watermarks.
        if (_isInputChannelShared)
        {
            throw new InvalidOperationException(
                "A watermark status can't be assigned to one of several subpartitions of a channel.");
        }

        SubpartitionStatus subpartitionStatus =
            _subpartitionStatuses[channelIndex][_subpartitionIndexes[channelIndex]];

        // only account for watermark status inputs that will result in a status change for the subpartition
        if (watermarkStatus.IsIdle && subpartitionStatus.WatermarkStatus.IsActive)
        {
            // handle active -> idle toggle for the subpartition
            subpartitionStatus.WatermarkStatus = WatermarkStatus.Idle;

            // the subpartition is now idle, therefore not aligned
            MarkWatermarkUnaligned(subpartitionStatus);

            // if all subpartitions of the valve are now idle, we need to output an idle stream status from
            // the valve (this also marks the valve as idle)
            if (!AllSubpartitions.Any(status => status.WatermarkStatus.IsActive))
            {
                // now that all subpartitions are idle and no subpartitions will continue to advance its
                // watermark, we should "flush" all watermarks across all subpartitions; effectively, this
                // means emitting the max watermark across all subpartitions as the new watermark. Also,
                // since we already try to advance the min watermark as subpartitions individually become
                // IDLE, here we only need to perform the flush if the watermark of the last active
                // subpartition that just became idle is the current min watermark.
                if (subpartitionStatus.Watermark == _lastOutputWatermark)
                {
                    FindAndOutputMaxWatermarkAcrossAllSubpartitions(output);
                }

                _lastOutputWatermarkStatus = WatermarkStatus.Idle;
                output.EmitWatermarkStatus(_lastOutputWatermarkStatus);
            }
            else if (subpartitionStatus.Watermark == _lastOutputWatermark)
            {
                // if the watermark of the subpartition that just became idle equals the last output
                // watermark (the previous overall min watermark), we may be able to find a new min watermark
                // from the remaining aligned subpartitions
                FindAndOutputNewMinWatermarkAcrossAlignedSubpartitions(output);
            }
        }
        else if (watermarkStatus.IsActive && subpartitionStatus.WatermarkStatus.IsIdle)
        {
            // handle idle -> active toggle for the subpartition
            subpartitionStatus.WatermarkStatus = WatermarkStatus.Active;

            // if the last watermark of the subpartition, before it was marked idle, is still larger than the
            // overall last output watermark of the valve, then we can set the subpartition to be aligned
            // already.
            if (subpartitionStatus.Watermark >= _lastOutputWatermark)
            {
                MarkWatermarkAligned(subpartitionStatus);
            }

            // if the valve was previously marked to be idle, mark it as active and output an active stream
            // status because at least one of the subpartitions is now active
            if (_lastOutputWatermarkStatus.IsIdle)
            {
                _lastOutputWatermarkStatus = WatermarkStatus.Active;
                output.EmitWatermarkStatus(_lastOutputWatermarkStatus);
            }
        }
    }

    private IEnumerable<SubpartitionStatus> AllSubpartitions =>
        _subpartitionStatuses.SelectMany(statuses => statuses.Values);

    private void FindAndOutputNewMinWatermarkAcrossAlignedSubpartitions(IDataOutput output)
    {
        // we acknowledge and output the new overall watermark if it really is aggregated from some remaining
        // aligned subpartition, and is also larger than the last output watermark
        if (_alignedSubpartitionStatuses.Peek() is { } first && first.Watermark > _lastOutputWatermark)
        {
            _lastOutputWatermark = first.Watermark;
            output.EmitWatermark(new Watermark(_lastOutputWatermark));
        }
    }

    private void FindAndOutputMaxWatermarkAcrossAllSubpartitions(IDataOutput output)
    {
        long maxWatermark = AllSubpartitions.Max(status => status.Watermark);
        if (maxWatermark > _lastOutputWatermark)
        {
            _lastOutputWatermark = maxWatermark;
            output.EmitWatermark(new Watermark(_lastOutputWatermark));
        }
    }

    /// <summary>Marks the <see cref="SubpartitionStatus"/> as watermark-aligned and adds it to the
    /// queue.</summary>
    private void MarkWatermarkAligned(SubpartitionStatus subpartitionStatus)
    {
        if (!subpartitionStatus.IsWatermarkAligned)
        {
            _alignedSubpartitionStatuses.Add(subpartitionStatus);
        }
    }

    /// <summary>Marks the <see cref="SubpartitionStatus"/> as watermark-unaligned and removes it from the
    /// queue.</summary>
    private void MarkWatermarkUnaligned(SubpartitionStatus subpartitionStatus)
    {
        if (subpartitionStatus.IsWatermarkAligned)
        {
            _alignedSubpartitionStatuses.Remove(subpartitionStatus);
            ((IHeapPriorityQueueElement)subpartitionStatus).InternalIndex =
                IHeapPriorityQueueElement.NotContained;
        }
    }

    [VisibleForTesting]
    internal SubpartitionStatus GetSubpartitionStatus(int channelIndex)
    {
        Debug.Assert(!_isInputChannelShared, "An input channel consumes multiple subpartitions.");
        return _subpartitionStatuses[channelIndex][_subpartitionIndexes[channelIndex]];
    }

    /// <summary>
    /// A <c>SubpartitionStatus</c> keeps track of a subpartition's last watermark, stream status, and whether
    /// or not the subpartition's current watermark is aligned with the overall watermark output from the
    /// valve.
    ///
    /// <para>There are 2 situations where a subpartition's watermark is not considered aligned:</para>
    ///
    /// <list type="bullet">
    /// <item><description>the current watermark status of the subpartition is idle</description></item>
    /// <item><description>the watermark status has resumed to be active, but the watermark of the
    /// subpartition hasn't caught up to the last output watermark from the valve yet.</description></item>
    /// </list>
    ///
    /// <para>NOTE: This class implements <see cref="IHeapPriorityQueueElement"/> to be managed by the queue
    /// of the valve, to help find minimum watermark.</para>
    /// </summary>
    internal sealed class SubpartitionStatus
        : IHeapPriorityQueueElement, IPriorityComparable<SubpartitionStatus>
    {
        /// <summary>This field holds the current physical index of this subpartition status when it is
        /// managed by the queue.</summary>
        private int _heapIndex = IHeapPriorityQueueElement.NotContained;

        public long Watermark { get; set; } = long.MinValue;

        public WatermarkStatus WatermarkStatus { get; set; } = WatermarkStatus.Active;

        /// <summary>Whether the subpartition is in the queue.</summary>
        public bool IsWatermarkAligned => _heapIndex != IHeapPriorityQueueElement.NotContained;

        int IHeapPriorityQueueElement.InternalIndex
        {
            get => _heapIndex;
            set => _heapIndex = value;
        }

        public int ComparePriorityTo(SubpartitionStatus other) => Watermark.CompareTo(other.Watermark);
    }
}
