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

using FlinkNet.Annotations;
using FlinkNet.Metrics;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>A <see cref="GenericMetricGroup"/> for representing the key part of a key-value metric group
/// pair.</summary>
/// <seealso cref="GenericValueMetricGroup"/>
/// <seealso cref="IMetricGroup.AddGroup(string, string)"/>
[Internal]
public class GenericKeyMetricGroup : GenericMetricGroup
{
    internal GenericKeyMetricGroup(IMetricRegistry registry, AbstractMetricGroup parent, string name)
        : base(registry, parent, name)
    {
    }

    public override IMetricGroup AddGroup(string key, string value) => AddGroup(key).AddGroup(value);

    protected override GenericMetricGroup CreateChildGroup(string name, ChildType childType) =>
        childType == ChildType.Value
            ? new GenericValueMetricGroup(Registry, this, name)
            : new GenericMetricGroup(Registry, this, name);
}
