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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Transformations;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Graph;

/// <summary>An edge in the streaming topology. One edge like this does not necessarily gets converted to a
/// connection between two job vertices (due to chaining/optimization).</summary>
[Internal]
public class StreamEdge
{
    private const long AlwaysFlushBufferTimeout = 0;

    /// <summary>
    /// Note that this field doesn't have to be unique among all <see cref="StreamEdge"/>s. It's enough if
    /// this field ensures that all logical instances of <see cref="StreamEdge"/> are unique, and
    /// <see cref="GetHashCode"/> are different and <see cref="Equals(object?)"/> returns false, for every
    /// possible pair of <see cref="StreamEdge"/>. Especially among two different <see cref="StreamEdge"/>s
    /// that are connecting the same pair of nodes.
    /// </summary>
    private readonly int _uniqueId;

    /// <summary>The name of the operator in the source vertex.</summary>
    private readonly string? _sourceOperatorName;

    /// <summary>The name of the operator in the target vertex.</summary>
    private readonly string? _targetOperatorName;

    private StreamPartitioner? _partitioner;

    private long _bufferTimeout;

    public StreamEdge(
        StreamNode sourceVertex,
        StreamNode targetVertex,
        int typeNumber,
        StreamPartitioner? outputPartitioner,
        OutputTag? outputTag)
        : this(
            sourceVertex,
            targetVertex,
            typeNumber,
            AlwaysFlushBufferTimeout,
            outputPartitioner,
            outputTag,
            StreamExchangeMode.Undefined,
            0,
            null)
    {
    }

    public StreamEdge(
        StreamNode sourceVertex,
        StreamNode targetVertex,
        int typeNumber,
        StreamPartitioner? outputPartitioner,
        OutputTag? outputTag,
        StreamExchangeMode exchangeMode,
        int uniqueId,
        IntermediateDataSetID? intermediateDatasetId)
        : this(
            sourceVertex,
            targetVertex,
            typeNumber,
            sourceVertex.BufferTimeout,
            outputPartitioner,
            outputTag,
            exchangeMode,
            uniqueId,
            intermediateDatasetId)
    {
    }

    public StreamEdge(
        StreamNode sourceVertex,
        StreamNode targetVertex,
        int typeNumber,
        long bufferTimeout,
        StreamPartitioner? outputPartitioner,
        OutputTag? outputTag,
        StreamExchangeMode exchangeMode,
        int uniqueId,
        IntermediateDataSetID? intermediateDatasetId)
    {
        SourceId = sourceVertex.Id;
        TargetId = targetVertex.Id;
        _uniqueId = uniqueId;
        TypeNumber = typeNumber;
        _bufferTimeout = bufferTimeout;
        _partitioner = outputPartitioner;
        OutputTag = outputTag;
        _sourceOperatorName = sourceVertex.OperatorName;
        _targetOperatorName = targetVertex.OperatorName;
        ExchangeMode = exchangeMode;
        IntermediateDatasetIdToProduce = intermediateDatasetId;
        EdgeId = string.Create(
            CultureInfo.InvariantCulture,
            $"{sourceVertex}_{targetVertex}_{typeNumber}_{outputPartitioner}_{uniqueId}");

        if (outputPartitioner is not null)
        {
            ConfigureKeyCorrelation(outputPartitioner);
        }
    }

    public int SourceId { get; }

    public int TargetId { get; }

    /// <summary>The type number of the input for co-tasks.</summary>
    public int TypeNumber { get; set; }

    /// <summary>The side-output tag (if any) of this <see cref="StreamEdge"/>.</summary>
    public OutputTag? OutputTag { get; }

    /// <summary>The <see cref="StreamPartitioner"/> on this <see cref="StreamEdge"/>.</summary>
    public StreamPartitioner? Partitioner
    {
        get => _partitioner;
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            ConfigureKeyCorrelation(value);
            _partitioner = value;
        }
    }

    public StreamExchangeMode ExchangeMode { get; internal set; }

    public long BufferTimeout
    {
        get => _bufferTimeout;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, -1);
            _bufferTimeout = value;
        }
    }

    public bool SupportsUnalignedCheckpoints { get; set; } = true;

    public override int GetHashCode() => HashCode.Combine(EdgeId, OutputTag);

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is StreamEdge that
                && GetType() == that.GetType()
                && EdgeId == that.EdgeId
                && Equals(OutputTag, that.OutputTag));

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"({_sourceOperatorName}-{SourceId} -> {_targetOperatorName}-{TargetId}"
                + $", typeNumber={TypeNumber}, outputPartitioner={Partitioner}, exchangeMode={ExchangeMode}"
                + $", bufferTimeout={BufferTimeout}, outputTag={OutputTag}, uniqueId={_uniqueId})");

    public IntermediateDataSetID? IntermediateDatasetIdToProduce { get; }

    public string EdgeId { get; }

    private void ConfigureKeyCorrelation(StreamPartitioner partitioner)
    {
        // Set a safe value of correlations based on the partitioner to ensure the program can
        // work normally by default. The final value of the correlations can be flexibly determined
        // by the operator.
        if (partitioner.IsPointwise)
        {
            IsIntraInputKeyCorrelated =
                partitioner is ForwardPartitioner and not ForwardForUnspecifiedPartitioner;
            AreInterInputsKeysCorrelated = false;
        }
        else
        {
            IsIntraInputKeyCorrelated = partitioner is not RebalancePartitioner;
            AreInterInputsKeysCorrelated = partitioner is not RebalancePartitioner;
        }
    }

    /// <summary>There are relationships between multiple inputs, if the data corresponding to a specific join
    /// key from one input is split, the corresponding join key data from the other inputs must be duplicated
    /// (meaning that it must be sent to the downstream nodes where the split data is sent).</summary>
    public bool AreInterInputsKeysCorrelated { get; private set; }

    /// <summary>For this edge the data corresponding to a specific join key must be sent to the same
    /// downstream subtask.</summary>
    public bool IsIntraInputKeyCorrelated { get; set; }
}
