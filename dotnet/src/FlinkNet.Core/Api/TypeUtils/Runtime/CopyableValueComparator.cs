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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>Comparator for all comparable <see cref="ICopyableValue{T}"/> types. It copies the
/// reference with the value's own method into an instance that it reuses.</summary>
/// <typeparam name="T">The value type.</typeparam>
[Internal]
public class CopyableValueComparator<T> : ValueComparator<T>
    where T : class, ICopyableValue<T>, IComparable<T>, new()
{
    public CopyableValueComparator(bool ascending)
        : base(ascending)
    {
        Reference = new T();
    }

    public override void SetReference(T toCompare) => toCompare.CopyTo(Reference!);

    public override TypeComparator<T> Duplicate() => new CopyableValueComparator<T>(AscendingComparison);
}
