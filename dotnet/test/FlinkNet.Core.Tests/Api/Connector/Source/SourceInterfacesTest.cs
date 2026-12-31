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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;
using FlinkNet.Metrics.Groups;
using FlinkNet.Tests.Api.Common.Functions;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the methods that a source does not have to implement.</summary>
public class SourceInterfacesTest
{
    [Fact]
    public void TestReader()
    {
        ISourceReader<int, TestingSplit> reader = new MinimalReader();

        reader.HandleSourceEvents(new TestingSourceEvent());
        reader.NotifyCheckpointComplete(1);
        reader.NotifyCheckpointAborted(1);
        var e = Assert.Throws<NotSupportedException>(() => reader.PauseOrResumeSplits([], []));

        Assert.StartsWith("This source reader does not support pausing or resuming splits", e.Message);
        Assert.Contains("`pipeline.watermark-alignment.allow-unaligned-source-splits'", e.Message);
    }

    [Fact]
    public void TestReaderContext()
    {
        var context = new MinimalReaderContext();

        Assert.Throws<NotSupportedException>(() => context.CurrentParallelism);
        Assert.Throws<NotSupportedException>(() => context.EmitWatermark(null!));
        var e = Assert.Throws<InvalidOperationException>(() => context.RuntimeContext);
        Assert.Equal("The runtime context has not been initialized.", e.Message);

        var runtimeContext = new TestRuntimeContext();
        context.RuntimeContext = runtimeContext;
        Assert.Same(runtimeContext, context.RuntimeContext);
    }

    [Fact]
    public void TestEnumerator()
    {
        ISplitEnumerator<TestingSplit, int> enumerator = new MinimalEnumerator();

        enumerator.HandleSourceEvent(1, new TestingSourceEvent());
        ((ICheckpointListener)enumerator).NotifyCheckpointComplete(1);
        enumerator.NotifyCheckpointAborted(1);
    }

    [Fact]
    public void TestEnumeratorContext()
    {
        var actualContext = new TestingSplitEnumeratorContext<TestingSplit>(1);
        ISplitEnumeratorContext<TestingSplit> context = actualContext;

        context.AssignSplit(new TestingSplit("a"), 2);
        context.AssignSplit(new TestingSplit("b"), 2);

        Assert.Equal([new TestingSplit("a"), new TestingSplit("b")], actualContext.AssignedSplits[2]);
        Assert.Throws<NotSupportedException>(
            () => context.SendEventToSourceReader(1, 1, new TestingSourceEvent()));
        Assert.Throws<NotSupportedException>(context.RegisteredReadersOfAttempts);
        Assert.Throws<NotSupportedException>(() => context.SetIsProcessingBacklog(true));
    }

    private sealed class TestingSourceEvent : ISourceEvent;

    private sealed class MinimalReader : ISourceReader<int, TestingSplit>
    {
        public void Start()
        {
        }

        public InputStatus PollNext(IReaderOutput<int> output) => InputStatus.EndOfInput;

        public IList<TestingSplit> SnapshotState(long checkpointId) => [];

        public Task IsAvailable() => Task.CompletedTask;

        public void AddSplits(IList<TestingSplit> splits)
        {
        }

        public void NotifyNoMoreSplits()
        {
        }

        public void Dispose()
        {
        }
    }

    private sealed class MinimalReaderContext : RichSourceReaderContext
    {
        public override string LocalHostName => "localhost";

        public override int IndexOfSubtask => 0;

        public override ISourceReaderMetricGroup GetMetricGroup() =>
            UnregisteredMetricsGroup.CreateSourceReaderMetricGroup();

        public override Configuration GetConfiguration() => new();

        public override void SendSplitRequest()
        {
        }

        public override void SendSourceEventToCoordinator(ISourceEvent sourceEvent)
        {
        }
    }

    private sealed class MinimalEnumerator : ISplitEnumerator<TestingSplit, int>
    {
        public void Start()
        {
        }

        public void HandleSplitRequest(int subtaskId, string? requesterHostname)
        {
        }

        public void AddSplitsBack(IList<TestingSplit> splits, int subtaskId)
        {
        }

        public void AddReader(int subtaskId)
        {
        }

        public int SnapshotState(long checkpointId) => 0;

        public void Dispose()
        {
        }
    }
}
