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

        static void AssertUsable(IOperatorIOMetricGroup io)
        {
            foreach (ICounter counter in new[]
                {
                    io.NumRecordsInCounter, io.NumRecordsOutCounter, io.NumBytesInCounter,
                    io.NumBytesOutCounter,
                })
            {
                counter.Inc(3);
                Assert.Equal(3, counter.Count);
            }
        }
    }
}
