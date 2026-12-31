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

using Xunit;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Checks that a function is opened once before it is used, and closed afterwards.</summary>
public sealed class LifeCycleChecker
{
    public bool OpenCalled { get; private set; }

    public bool CloseCalled { get; private set; }

    public void Open()
    {
        Assert.False(OpenCalled, "Open was called before.");
        Assert.False(CloseCalled, "Close called before open.");
        OpenCalled = true;
    }

    public void Use()
    {
        Assert.True(OpenCalled, "Open was not called before run.");
        Assert.False(CloseCalled, "Close was called before run.");
    }

    public void Close()
    {
        Assert.True(OpenCalled, "Open was not called before close.");
        CloseCalled = true;
    }
}
