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

using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>Tests for <see cref="InternalKeyContextImpl{TKey}"/>.</summary>
public class InternalKeyContextImplTest
{
    [Fact]
    public void TestSetKeyGroupIndexWithinRange()
    {
        var integerInternalKeyContext = new InternalKeyContextImpl<int>(KeyGroupRange.Of(0, 128), 4096);

        // There will be no exception thrown since the key group index is within the range.
        integerInternalKeyContext.SetCurrentKeyGroupIndex(64);
        Assert.Equal(64, integerInternalKeyContext.CurrentKeyGroupIndex);
    }

    [Fact]
    public void TestSetKeyGroupIndexOutOfRange()
    {
        var integerInternalKeyContext = new InternalKeyContextImpl<int>(KeyGroupRange.Of(0, 128), 4096);

        // There will be an ArgumentException thrown since the key group index is out of the range.
        Assert.ThrowsAny<ArgumentException>(() => integerInternalKeyContext.SetCurrentKeyGroupIndex(2048));
    }
}
