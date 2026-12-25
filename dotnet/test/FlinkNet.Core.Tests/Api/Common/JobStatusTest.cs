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

public class JobStatusTest
{
    [Theory]
    [InlineData(JobStatus.Initializing, false, false)]
    [InlineData(JobStatus.Created, false, false)]
    [InlineData(JobStatus.Running, false, false)]
    [InlineData(JobStatus.Failing, false, false)]
    [InlineData(JobStatus.Failed, true, true)]
    [InlineData(JobStatus.Cancelling, false, false)]
    [InlineData(JobStatus.Canceled, true, true)]
    [InlineData(JobStatus.Finished, true, true)]
    [InlineData(JobStatus.Restarting, false, false)]
    [InlineData(JobStatus.Suspended, true, false)]
    [InlineData(JobStatus.Reconciling, false, false)]
    public void TestTerminalStates(JobStatus status, bool isTerminal, bool isGloballyTerminal)
    {
        Assert.Equal(isTerminal, status.IsTerminalState());
        Assert.Equal(isGloballyTerminal, status.IsGloballyTerminalState());
    }
}
