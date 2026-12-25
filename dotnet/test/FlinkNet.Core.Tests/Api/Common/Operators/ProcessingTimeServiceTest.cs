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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Util.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators;

/// <summary>Tests for the methods that <see cref="IProcessingTimeService"/> implements itself.</summary>
public class ProcessingTimeServiceTest
{
    [Fact]
    public void TestRegisterTimerWithAction()
    {
        var testingService = new TestingProcessingTimeService();
        IProcessingTimeService service = testingService;
        var times = new List<long>();

        IScheduledFuture future = service.RegisterTimer(5, times.Add);

        Assert.Same(testingService, future);
        Assert.Equal(5, testingService.Timestamp);
        testingService.Target!.OnProcessingTime(7);
        Assert.Equal([7], times);
        Assert.Throws<ArgumentNullException>(() => service.RegisterTimer(5, (Action<long>)null!));
    }

    private sealed class TestingProcessingTimeService : IProcessingTimeService, IScheduledFuture
    {
        public long Timestamp { get; private set; }

        public IProcessingTimeService.IProcessingTimeCallback? Target { get; private set; }

        public Task Completion => throw new NotSupportedException();

        public long GetCurrentProcessingTime() => 0;

        public IScheduledFuture RegisterTimer(
            long timestamp, IProcessingTimeService.IProcessingTimeCallback target)
        {
            Timestamp = timestamp;
            Target = target;
            return this;
        }

        public bool Cancel() => throw new NotSupportedException();
    }
}
