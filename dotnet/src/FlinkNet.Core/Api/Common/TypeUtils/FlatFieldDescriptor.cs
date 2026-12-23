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
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>A field of a composite type that is not composite itself, with its position among all
/// such fields, including those of nested types.</summary>
[PublicEvolving]
public class FlatFieldDescriptor
{
    /// <exception cref="ArgumentException">If the type is a composite type.</exception>
    public FlatFieldDescriptor(int position, TypeInformation type)
    {
        if (type is ICompositeType)
        {
            throw new ArgumentException("A flattened field can not be a composite type");
        }
        Position = position;
        Type = type;
    }

    public int Position { get; }

    public TypeInformation Type { get; }

    public override string ToString() => $"FlatFieldDescriptor [position={Position} typeInfo={Type}]";
}
