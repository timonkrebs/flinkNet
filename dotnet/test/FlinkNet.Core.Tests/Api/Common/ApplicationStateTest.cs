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

using FlinkNet.Api.Common;
using Xunit;

namespace FlinkNet.Tests.Api.Common;

public class ApplicationStateTest
{
    /// <summary>Only a globally terminal status has a corresponding state of an application, which is
    /// terminal as well.</summary>
    [Fact]
    public void TestFromJobStatus()
    {
        Assert.Equal(ApplicationState.Failed, ApplicationStates.FromJobStatus(JobStatus.Failed));
        Assert.Equal(ApplicationState.Canceled, ApplicationStates.FromJobStatus(JobStatus.Canceled));
        Assert.Equal(ApplicationState.Finished, ApplicationStates.FromJobStatus(JobStatus.Finished));

        foreach (JobStatus status in Enum.GetValues<JobStatus>())
        {
            if (status.IsGloballyTerminalState())
            {
                Assert.True(ApplicationStates.FromJobStatus(status).IsTerminalState());
            }
            else
            {
                Assert.Throws<ArgumentException>(() => ApplicationStates.FromJobStatus(status));
            }
        }
    }

    [Theory]
    [InlineData(ApplicationState.Created)]
    [InlineData(ApplicationState.Running)]
    [InlineData(ApplicationState.Failing)]
    [InlineData(ApplicationState.Canceling)]
    public void TestNonTerminalStates(ApplicationState state) =>
        Assert.False(state.IsTerminalState());
}
