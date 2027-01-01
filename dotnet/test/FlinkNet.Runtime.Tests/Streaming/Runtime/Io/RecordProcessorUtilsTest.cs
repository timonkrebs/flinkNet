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

using FlinkNet.Api.Functions;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Test for <see cref="RecordProcessorUtils"/>.</summary>
public class RecordProcessorUtilsTest
{
    private static readonly StreamRecord<string> Record = new("test");

    [Fact]
    public void TestGetRecordProcessor()
    {
        var input1 = new TestOperator();
        var input2 = new TestKeyContextHandlerOperator(true, true);
        var input3 = new TestKeyContextHandlerOperator(false, true);

        RecordProcessorUtils.GetRecordProcessor(input1)(Record);
        Assert.Equal(["SetKeyContextElement", "ProcessElement"], input1.Calls);

        RecordProcessorUtils.GetRecordProcessor(input2)(Record);
        Assert.Equal(["SetKeyContextElement", "ProcessElement"], input2.Calls);

        RecordProcessorUtils.GetRecordProcessor(input3)(Record);
        Assert.Equal(["ProcessElement"], input3.Calls);
    }

    [Fact]
    public void TestGetRecordProcessor1()
    {
        var operator1 = new TestOperator();
        var operator2 = new TestKeyContextHandlerOperator(true, true);
        var operator3 = new TestKeyContextHandlerOperator(false, true);

        RecordProcessorUtils.GetRecordProcessor1(operator1)(Record);
        Assert.Equal(["SetKeyContextElement1", "ProcessElement1"], operator1.Calls);

        RecordProcessorUtils.GetRecordProcessor1(operator2)(Record);
        Assert.Equal(["SetKeyContextElement1", "ProcessElement1"], operator2.Calls);

        RecordProcessorUtils.GetRecordProcessor1(operator3)(Record);
        Assert.Equal(["ProcessElement1"], operator3.Calls);
    }

    [Fact]
    public void TestGetRecordProcessor2()
    {
        var operator1 = new TestOperator();
        var operator2 = new TestKeyContextHandlerOperator(true, true);
        var operator3 = new TestKeyContextHandlerOperator(true, false);

        RecordProcessorUtils.GetRecordProcessor2(operator1)(Record);
        Assert.Equal(["SetKeyContextElement2", "ProcessElement2"], operator1.Calls);

        RecordProcessorUtils.GetRecordProcessor2(operator2)(Record);
        Assert.Equal(["SetKeyContextElement2", "ProcessElement2"], operator2.Calls);

        RecordProcessorUtils.GetRecordProcessor2(operator3)(Record);
        Assert.Equal(["ProcessElement2"], operator3.Calls);
    }

    [Fact]
    public void TestOverrideSetKeyContextElementForOneInputStreamOperator()
    {
        // test no override
        var noOverride = new NoOverrideOneInputStreamOperator();
        RecordProcessorUtils.GetRecordProcessor(noOverride)(Record);
        Assert.Equal(["ProcessElement"], noOverride.Calls);

        // test override "SetKeyContextElement"
        var overrideSetKeyContext = new OverrideSetKeyContextOneInputStreamOperator();
        RecordProcessorUtils.GetRecordProcessor(overrideSetKeyContext)(Record);
        Assert.Equal(["SetKeyContextElement", "ProcessElement"], overrideSetKeyContext.Calls);

        // test override "SetKeyContextElement1"
        var overrideSetKeyContext1 = new OverrideSetKeyContext1OneInputStreamOperator();
        RecordProcessorUtils.GetRecordProcessor(overrideSetKeyContext1)(Record);
        Assert.Equal(["SetKeyContextElement1", "ProcessElement"], overrideSetKeyContext1.Calls);
    }

    [Fact]
    public void TestOverrideSetKeyContextElementForTwoInputStreamOperator()
    {
        // test no override
        var noOverride = new NoOverrideTwoInputStreamOperator();
        RecordProcessorUtils.GetRecordProcessor1(noOverride)(Record);
        RecordProcessorUtils.GetRecordProcessor2(noOverride)(Record);
        Assert.Equal(["ProcessElement1", "ProcessElement2"], noOverride.Calls);

        // test override "SetKeyContextElement1" and "SetKeyContextElement2"
        var overridden = new OverrideSetKeyContext1AndSetKeyContext2TwoInputStreamOperator();
        RecordProcessorUtils.GetRecordProcessor1(overridden)(Record);
        RecordProcessorUtils.GetRecordProcessor2(overridden)(Record);
        Assert.Equal(
            ["SetKeyContextElement1", "ProcessElement1", "SetKeyContextElement2", "ProcessElement2"],
            overridden.Calls);
    }

    /// <summary>An operator with key selectors that fail, so a test notices if the key of a record is
    /// read.</summary>
    private abstract class NoOverrideOperator : AbstractStreamOperator<string>
    {
        protected NoOverrideOperator()
        {
            var environment = new TestEnvironment();
            var config = new StreamConfig(environment.TaskConfiguration) { OperatorID = new() };
            config.SetStatePartitioner(0, new FailingKeySelector());
            config.SetStatePartitioner(1, new FailingKeySelector());
            Setup(
                new MockStreamTask(environment, new TestProcessingTimeService()),
                config,
                new RecordingOutput<string>());
        }

        public List<string> Calls { get; } = [];

        public override bool HasKeyContext1 => false;

        public override bool HasKeyContext2 => false;
    }

    private sealed class FailingKeySelector : IKeySelector<string, string>
    {
        public string GetKey(string value) => throw new InvalidOperationException("The key is not needed.");
    }

    private class NoOverrideOneInputStreamOperator
        : NoOverrideOperator, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => Calls.Add("ProcessElement");
    }

    private sealed class OverrideSetKeyContextOneInputStreamOperator
        : NoOverrideOneInputStreamOperator, IOneInputStreamOperator<string, string>
    {
        void IInput<string>.SetKeyContextElement(StreamRecord<string> record) =>
            Calls.Add("SetKeyContextElement");
    }

    private sealed class OverrideSetKeyContext1OneInputStreamOperator : NoOverrideOneInputStreamOperator
    {
        public override void SetKeyContextElement1(StreamRecord record) => Calls.Add("SetKeyContextElement1");
    }

    private class NoOverrideTwoInputStreamOperator
        : NoOverrideOperator, ITwoInputStreamOperator<string, string, string>
    {
        public void ProcessElement1(StreamRecord<string> element) => Calls.Add("ProcessElement1");

        public void ProcessElement2(StreamRecord<string> element) => Calls.Add("ProcessElement2");
    }

    private sealed class OverrideSetKeyContext1AndSetKeyContext2TwoInputStreamOperator
        : NoOverrideTwoInputStreamOperator
    {
        public override void SetKeyContextElement1(StreamRecord record) => Calls.Add("SetKeyContextElement1");

        public override void SetKeyContextElement2(StreamRecord record) => Calls.Add("SetKeyContextElement2");
    }

    private class TestOperator : IInput<string>, ITwoInputStreamOperator<string, string, string>
    {
        public List<string> Calls { get; } = [];

        public object? CurrentKey => null;

        public IOperatorMetricGroup MetricGroup => null!;

        public OperatorID OperatorID => null!;

        public void ProcessElement(StreamRecord<string> element) => Calls.Add("ProcessElement");

        public void ProcessWatermark(Watermark mark)
        {
        }

        public void ProcessWatermarkStatus(WatermarkStatus watermarkStatus)
        {
        }

        public void ProcessLatencyMarker(LatencyMarker latencyMarker)
        {
        }

        public void SetKeyContextElement(StreamRecord<string> record) => Calls.Add("SetKeyContextElement");

        public void NotifyCheckpointComplete(long checkpointId)
        {
        }

        public void SetCurrentKey(object key)
        {
        }

        public void Open()
        {
        }

        public void Finish()
        {
        }

        public void Close()
        {
        }

        public void PrepareSnapshotPreBarrier(long checkpointId)
        {
        }

        public OperatorSnapshotFutures SnapshotState(
            long checkpointId,
            long timestamp,
            CheckpointOptions checkpointOptions,
            ICheckpointStreamFactory storageLocation) => new();

        public void InitializeState(IStreamTaskStateInitializer streamTaskStateManager)
        {
        }

        public void SetKeyContextElement1(StreamRecord record) => Calls.Add("SetKeyContextElement1");

        public void SetKeyContextElement2(StreamRecord record) => Calls.Add("SetKeyContextElement2");

        public void ProcessElement1(StreamRecord<string> element) => Calls.Add("ProcessElement1");

        public void ProcessElement2(StreamRecord<string> element) => Calls.Add("ProcessElement2");

        public void ProcessWatermark1(Watermark mark)
        {
        }

        public void ProcessWatermark2(Watermark mark)
        {
        }

        public void ProcessLatencyMarker1(LatencyMarker latencyMarker)
        {
        }

        public void ProcessLatencyMarker2(LatencyMarker latencyMarker)
        {
        }

        public void ProcessWatermarkStatus1(WatermarkStatus watermarkStatus)
        {
        }

        public void ProcessWatermarkStatus2(WatermarkStatus watermarkStatus)
        {
        }
    }

    private sealed class TestKeyContextHandlerOperator(bool hasKeyContext1, bool hasKeyContext2)
        : TestOperator, IKeyContextHandler
    {
        public bool HasKeyContext => hasKeyContext1;

        public bool HasKeyContext1 => hasKeyContext1;

        public bool HasKeyContext2 => hasKeyContext2;
    }
}
