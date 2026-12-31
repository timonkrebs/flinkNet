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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Runtime.StreamRecords;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.FlinkSerializedData;

namespace FlinkNet.Tests.Runtime;

/// <summary>Reads the files that Flink 1.11 to 2.2 have written for Java's upgrade tests of the serializers
/// of <c>flink-runtime</c>.</summary>
public class FlinkSerializedDataTest
{
    private static readonly ILookup<string, string> DirectoriesBySpecification =
        FindDirectories("flink-runtime");

    /// <summary>These serializers are not ported yet, or not needed.</summary>
    private static readonly string[] OtherSpecifications =
    [
        "arraylist-serializer",
        "global-window-serializer",
        "java-serializer",
        "time-window-serializer",
        "ttl-aware-serializer-string-value",
        "ttl-aware-serializer-ttl-value",
        "union-serializer-one",
        "union-serializer-two",
    ];

    private static readonly Dictionary<string, ISpecification> Specifications = new()
    {
        ["buffer-entry-serializer"] = Specify(
            new IntervalJoinOperator.BufferEntrySerializer<string>(StringSerializer.Instance),
            new IntervalJoinOperator.BufferEntry<string>("hello", false)),
        ["stream-element-serializer"] = Specify<StreamElement>(
            new StreamElementSerializer<string>(StringSerializer.Instance),
            new StreamRecord<string>("key", 123456)),
        ["timer-serializer"] = Specify(
            new TimerSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance),
            new TimerHeapInternalTimer<string, int>(12345, "key", 678)),
        ["ttl-serializer"] = Specify(
            new TtlSerializer<string>(LongSerializer.Instance, StringSerializer.Instance),
            new TtlValue<string>("hello Gordon", 13)),
        ["void-namespace-serializer"] =
            Specify(VoidNamespaceSerializer.Instance, VoidNamespace.Instance),
    };

    public static TheoryData<string> SpecificationNames => new(Specifications.Keys);

    [Theory]
    [MemberData(nameof(SpecificationNames))]
    public void TestReadDataOfFlink(string specification) =>
        Assert.All(
            DirectoriesBySpecification[specification],
            directory => Specifications[specification].AssertCompatible(directory));

    [Fact]
    public void TestSpecificationsAreComplete() =>
        Assert.Equal(
            DirectoriesBySpecification.Select(directories => directories.Key).Order(),
            Specifications.Keys.Concat(OtherSpecifications).Order());
}
