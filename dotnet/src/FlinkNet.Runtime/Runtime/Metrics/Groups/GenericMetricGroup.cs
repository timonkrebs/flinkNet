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
using FlinkNet.Runtime.Metrics.Dump;

namespace FlinkNet.Runtime.Metrics.Groups;

/// <summary>A simple named <see cref="IMetricGroup"/> that is used to hold subgroups of metrics.</summary>
[Internal]
public class GenericMetricGroup : AbstractMetricGroup
{
    private readonly AbstractMetricGroup? _parent;

    /// <summary>The name of this group.</summary>
    private readonly string _name;

    public GenericMetricGroup(IMetricRegistry registry, AbstractMetricGroup? parent, string name)
        : base(registry, [.. parent?.GetScopeComponents() ?? [], name], parent)
    {
        _parent = parent;
        _name = name;
    }

    protected internal override QueryScopeInfo CreateQueryServiceMetricInfo(ICharacterFilter filter) =>
        _parent!.GetQueryServiceMetricInfo(filter).Copy(filter.FilterCharacters(_name));

    protected internal override string GetGroupName(ICharacterFilter filter) =>
        filter.FilterCharacters(_name);
}
