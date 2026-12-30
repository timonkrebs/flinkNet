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

using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Event;

namespace FlinkNet.Tests.Runtime.Io.Network.Util;

/// <summary>A task event used in various tests.</summary>
public class TestTaskEvent(double val0, long val1) : TaskEvent
{
    private double _val0 = val0;
    private long _val1 = val1;

    public TestTaskEvent()
        : this(0, 0)
    {
    }

    public override void Write(IDataOutputView output)
    {
        output.WriteDouble(_val0);
        output.WriteLong(_val1);
    }

    public override void Read(IDataInputView input)
    {
        _val0 = input.ReadDouble();
        _val1 = input.ReadLong();
    }

    public override bool Equals(object? obj) =>
        obj is TestTaskEvent other && _val0.Equals(other._val0) && _val1 == other._val1;

    public override int GetHashCode() => 0;
}
