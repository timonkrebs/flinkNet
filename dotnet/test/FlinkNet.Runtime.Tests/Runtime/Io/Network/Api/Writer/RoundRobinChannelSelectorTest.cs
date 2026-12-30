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

using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>This class checks the functionality of the <see cref="RoundRobinChannelSelector{T}"/> class.
/// Java's test is called <c>DefaultChannelSelectorTest</c>.</summary>
public class RoundRobinChannelSelectorTest
{
    /// <summary>This test checks the channel selection.</summary>
    [Fact]
    public void ChannelSelect()
    {
        var dummyRecord = new StringValue("abc");
        var selector = new RoundRobinChannelSelector<StringValue>();
        selector.Setup(2);
        Assert.False(selector.IsBroadcast);

        Assert.Equal([0, 1, 0], Enumerable.Range(0, 3).Select(_ => selector.SelectChannel(dummyRecord)));
    }
}
