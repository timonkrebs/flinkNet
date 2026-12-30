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
using FlinkNet.Runtime.Io.Network.Api.Serialization;

namespace FlinkNet.Runtime.Event;

/// <summary>
/// Subclasses of this event are recognized as events exchanged by the core runtime.
///
/// <para>These known and common events go through special code paths of the <see cref="EventSerializer"/>,
/// rather than through generic serialization. So they can be immutable.</para>
/// </summary>
public abstract class RuntimeEvent : AbstractEvent
{
    public override void Write(IDataOutputView output) => throw NeverCalled();

    public override void Read(IDataInputView input) => throw NeverCalled();

    private static NotSupportedException NeverCalled() => new("This method should never be called");
}
