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


using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A <see cref="FlatFieldDescriptor"/> with the name of the field.
///
/// <para>PORT NOTE: a nested class of <c>PojoTypeInfo</c> in Java.</para>
/// </summary>
public class NamedFlatFieldDescriptor(string name, int position, TypeInformation type)
    : FlatFieldDescriptor(position, type)
{
    public string FieldName { get; } = name;

    public override string ToString() =>
        $"NamedFlatFieldDescriptor [name={FieldName} position={Position} typeInfo={Type}]";
}
