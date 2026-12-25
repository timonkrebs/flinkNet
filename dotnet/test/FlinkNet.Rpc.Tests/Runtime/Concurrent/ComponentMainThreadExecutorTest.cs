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

using FlinkNet.Runtime.Concurrent;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for the <see cref="IComponentMainThreadExecutor"/>.</summary>
public class ComponentMainThreadExecutorTest
{
    [Fact]
    public void TheDummyRejectsEverything()
    {
        var executor = new IComponentMainThreadExecutor.DummyComponentMainThreadExecutor("not started yet");

        foreach (Action call in new Action[]
                 {
                     executor.AssertRunningInMainThread,
                     () => executor.Execute(() => { }),
                     () => executor.Schedule(() => { }, TimeSpan.Zero),
                     () => executor.Schedule(() => 1, TimeSpan.Zero),
                     () => executor.ScheduleAtFixedRate(() => { }, TimeSpan.Zero, TimeSpan.Zero),
                     () => executor.ScheduleWithFixedDelay(() => { }, TimeSpan.Zero, TimeSpan.Zero),
                 })
        {
            Assert.Equal("not started yet", Assert.Throws<NotSupportedException>(call).Message);
        }
    }
}
