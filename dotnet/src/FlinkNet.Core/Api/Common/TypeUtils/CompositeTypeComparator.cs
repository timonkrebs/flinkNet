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

namespace FlinkNet.Api.Common.TypeUtils;

/// <summary>Base class for the comparators of composite types, which compare several
/// fields.</summary>
/// <typeparam name="T">The data type that the comparator works on.</typeparam>
[PublicEvolving]
public abstract class CompositeTypeComparator<T> : TypeComparator<T>
{
    public override TypeComparator[] GetFlatComparators()
    {
        var flatComparators = new List<TypeComparator>();
        GetFlatComparator(flatComparators);
        return flatComparators.ToArray();
    }

    /// <summary>Adds the comparators of all key fields to the given list. A key field of a
    /// composite type is replaced by its own key fields.</summary>
    public abstract void GetFlatComparator(List<TypeComparator> flatComparators);
}
