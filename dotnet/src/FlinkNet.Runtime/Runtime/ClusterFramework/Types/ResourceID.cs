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

using FlinkNet.Util;

namespace FlinkNet.Runtime.ClusterFramework.Types;

/// <summary>
/// Class for Resource Ids that Flink's ResourceManager and TaskManagers assign to the TaskManagers.
/// </summary>
public sealed class ResourceID : IEquatable<ResourceID>
{
    private readonly string _resourceId;

    /// <param name="resourceId">the id</param>
    /// <param name="metadata">a description of the TaskManager, which is not part of its identity</param>
    public ResourceID(string resourceId, string metadata = "")
    {
        ArgumentNullException.ThrowIfNull(resourceId);
        ArgumentNullException.ThrowIfNull(metadata);
        _resourceId = resourceId;
        Metadata = metadata;
    }

    /// <summary>Gets the Resource Id as string.</summary>
    public string ResourceIdString => _resourceId;

    /// <summary>A description of the TaskManager, or an empty text.</summary>
    public string Metadata { get; }

    /// <summary>The id together with the description, for messages.</summary>
    public string StringWithMetadata =>
        string.IsNullOrWhiteSpace(Metadata) ? _resourceId : $"{_resourceId}({Metadata})";

    /// <summary>Generate a random resource id.</summary>
    public static ResourceID Generate() => new(new AbstractID().ToString());

    public bool Equals(ResourceID? other) => other != null && _resourceId == other._resourceId;

    public override bool Equals(object? obj) => Equals(obj as ResourceID);

    public override int GetHashCode() => JavaPrimitives.HashCode(_resourceId);

    public override string ToString() => _resourceId;
}
