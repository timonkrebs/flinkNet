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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

public class PojoSubclassComparatorTest : ComparatorTestBase<PojoContainingTuple>
{
    protected override TypeComparator<PojoContainingTuple> CreateComparator(bool ascending) =>
        ComparatorTestUtils.CreateComparator<PojoContainingTuple>(("TheTuple.*", ascending));

    protected override TypeSerializer<PojoContainingTuple> CreateSerializer() =>
        TypeInformation.Of<PojoContainingTuple>().CreateSerializer(new SerializerConfigImpl());

    protected override PojoContainingTuple[] GetSortedTestData() =>
    [
        new Subclass(1, 1L, 1L, 17L),
        new Subclass(2, 2L, 2L, 42L),
        new Subclass(8519, 85190L, 85190L, 117L),
        new Subclass(8520, 85191L, 85191L, 93L),
    ];

    public class Subclass : PojoContainingTuple
    {
        public long AdditionalField;

        public Subclass()
        {
        }

        public Subclass(int i, long l1, long l2, long additionalField)
            : base(i, l1, l2)
        {
            AdditionalField = additionalField;
        }
    }
}
