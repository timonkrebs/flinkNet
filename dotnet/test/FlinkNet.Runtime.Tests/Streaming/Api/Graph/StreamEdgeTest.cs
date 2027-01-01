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

using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Transformations;
using FlinkNet.Streaming.Runtime.Partitioner;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Graph;

/// <summary>Tests for <see cref="StreamEdge"/> and <see cref="NonChainedOutput"/>. Not in Java.</summary>
public class StreamEdgeTest
{
    private readonly StreamNode _source = new(1, "source") { BufferTimeout = 100 };

    private readonly StreamNode _target = new(2, "target");

    [Fact]
    public void TestEquality()
    {
        StreamEdge edge = Edge(0);
        Assert.Equal(edge, Edge(0));
        Assert.Equal(edge.GetHashCode(), Edge(0).GetHashCode());

        // two edges can connect the same nodes
        Assert.NotEqual(edge, Edge(1));

        // a side output is another edge
        Assert.NotEqual(
            edge, new StreamEdge(_source, _target, 0, new ForwardPartitioner(), new OutputTag<int>("late")));

        // changing an edge doesn't make it another one
        edge.Partitioner = new RebalancePartitioner();
        edge.TypeNumber = 2;
        edge.BufferTimeout = -1;
        Assert.Equal(edge, Edge(0));

        StreamEdge Edge(int uniqueId) =>
            new(
                _source, _target, 0, new ForwardPartitioner(), null, StreamExchangeMode.Undefined, uniqueId,
                null);
    }

    [Fact]
    public void TestProperties()
    {
        var dataSetID = new IntermediateDataSetID();
        var edge = new StreamEdge(
            _source, _target, 1, new ShufflePartitioner(), null, StreamExchangeMode.Batch, 3, dataSetID);

        Assert.Equal(1, edge.SourceId);
        Assert.Equal(2, edge.TargetId);
        Assert.Equal(1, edge.TypeNumber);
        Assert.Equal(100, edge.BufferTimeout);
        Assert.Equal(StreamExchangeMode.Batch, edge.ExchangeMode);
        Assert.Equal(dataSetID, edge.IntermediateDatasetIdToProduce);
        Assert.True(edge.SupportsUnalignedCheckpoints);
        Assert.Equal("source-1_target-2_1_SHUFFLE_3", edge.EdgeId);
        Assert.Equal(
            "(source-1 -> target-2, typeNumber=1, outputPartitioner=SHUFFLE, exchangeMode=Batch, "
                + "bufferTimeout=100, outputTag=, uniqueId=3)",
            edge.ToString());

        Assert.Throws<ArgumentOutOfRangeException>(() => edge.BufferTimeout = -2);
        edge.BufferTimeout = 50;
        Assert.Equal(50, edge.BufferTimeout);
        Assert.Equal(0, new StreamEdge(_source, _target, 0, null, null).BufferTimeout);
    }

    /// <summary>Whether an operator can split the records of a key.</summary>
    [Fact]
    public void TestKeyCorrelation()
    {
        AssertCorrelation(new ForwardPartitioner(), intraInput: true, interInputs: false);
        AssertCorrelation(new ForwardForUnspecifiedPartitioner(), intraInput: false, interInputs: false);
        AssertCorrelation(new RescalePartitioner(), intraInput: false, interInputs: false);
        AssertCorrelation(new RebalancePartitioner(), intraInput: false, interInputs: false);
        AssertCorrelation(new GlobalPartitioner(), intraInput: true, interInputs: true);

        void AssertCorrelation(StreamPartitioner partitioner, bool intraInput, bool interInputs)
        {
            var created = new StreamEdge(_source, _target, 0, partitioner, null);
            var changed = new StreamEdge(_source, _target, 0, null, null) { Partitioner = partitioner };
            foreach (StreamEdge edge in (StreamEdge[])[created, changed])
            {
                Assert.Same(partitioner, edge.Partitioner);
                Assert.Equal(intraInput, edge.IsIntraInputKeyCorrelated);
                Assert.Equal(interInputs, edge.AreInterInputsKeysCorrelated);
            }
        }
    }

    [Fact]
    public void TestNonChainedOutput()
    {
        var dataSetID = new IntermediateDataSetID();
        NonChainedOutput output = Output(dataSetID, false);

        Assert.Equal(output, Output(dataSetID, true));
        Assert.Equal(output.GetHashCode(), Output(dataSetID, true).GetHashCode());
        Assert.NotEqual(output, Output(new IntermediateDataSetID(), false));
        Assert.Null(output.PersistentDataSetId);
        Assert.Equal(dataSetID, Output(dataSetID, true).PersistentDataSetId);

        static NonChainedOutput Output(IntermediateDataSetID dataSetID, bool isPersistent) =>
            new(
                true, 1, 4, 128, 100, isPersistent, dataSetID, null, new RebalancePartitioner(),
                ResultPartitionType.PipelinedBounded);
    }
}
