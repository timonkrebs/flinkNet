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

using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using Xunit;

namespace FlinkNet.Tests.Metrics;

public class UnregisteredMetricsGroupTest
{
    [Fact]
    public void TestOperatorMetricGroup()
    {
        IOperatorMetricGroup group = UnregisteredMetricsGroup.CreateOperatorMetricGroup();

        ICounter counter = group.Counter("counter");
        counter.Inc();
        Assert.Equal(1, counter.Count);
        AssertUsable(group.IOMetricGroup);
        AssertUsable(UnregisteredMetricsGroup.CreateOperatorIOMetricGroup());
    }

    [Fact]
    public void TestSourceReaderMetricGroup()
    {
        ISourceReaderMetricGroup group = UnregisteredMetricsGroup.CreateSourceReaderMetricGroup();

        AssertUsable(group.IOMetricGroup);
        AssertUsable(group.NumRecordsInErrorsCounter);
        group.SetPendingBytesGauge(new ConstantGauge(1));
        group.SetPendingRecordsGauge(new ConstantGauge(1));
    }

    [Fact]
    public void TestSplitEnumeratorMetricGroup()
    {
        var gauge = new ConstantGauge(1);

        Assert.Same(
            gauge,
            UnregisteredMetricsGroup.CreateSplitEnumeratorMetricGroup().SetUnassignedSplitsGauge(gauge));
    }

    [Fact]
    public void TestSinkWriterMetricGroup()
    {
        ISinkWriterMetricGroup group = UnregisteredMetricsGroup.CreateSinkWriterMetricGroup();

        AssertUsable(group.IOMetricGroup);
        AssertUsable(
            group.NumRecordsOutErrorsCounter, group.NumRecordsSendErrorsCounter, group.NumRecordsSendCounter,
            group.NumBytesSendCounter);
        group.SetCurrentSendTimeGauge(new ConstantGauge(1));
    }

    [Fact]
    public void TestCacheMetricGroup()
    {
        ICacheMetricGroup group = UnregisteredMetricsGroup.CreateCacheMetricGroup();

        group.HitCounter(new SimpleCounter());
        group.MissCounter(new SimpleCounter());
        group.LoadCounter(new SimpleCounter());
        group.NumLoadFailuresCounter(new SimpleCounter());
        group.LatestLoadTimeGauge(new ConstantGauge(1));
        group.NumCachedRecordsGauge(new ConstantGauge(1));
        group.NumCachedBytesGauge(new ConstantGauge(1));
    }

    private static void AssertUsable(IOperatorIOMetricGroup io) =>
        AssertUsable(
            io.NumRecordsInCounter, io.NumRecordsOutCounter, io.NumBytesInCounter, io.NumBytesOutCounter);

    private static void AssertUsable(params ICounter[] counters)
    {
        foreach (ICounter counter in counters)
        {
            counter.Inc(3);
            Assert.Equal(3, counter.Count);
        }
    }

    private sealed class ConstantGauge(long value) : IGauge<long>
    {
        public long GetValue() => value;
    }
}
