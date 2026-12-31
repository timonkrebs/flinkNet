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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>
/// Test for <see cref="TimerSerializer{TKey, TNamespace}"/>.
///
/// <para>PORT NOTE: Java's namespaces are <c>TimeWindow</c>s, which are not ported yet. A tuple with a start
/// and an end is similar.</para>
/// </summary>
public class TimerSerializerTest : SerializerTestBase<TimerHeapInternalTimer<long, Tuple2<long, long>>>
{
    private static readonly TypeSerializer<long> KeySerializer = LongSerializer.Instance;

    private static readonly TypeSerializer<Tuple2<long, long>> NamespaceSerializer =
        TypeInformation.Of<Tuple2<long, long>>().CreateSerializer(new SerializerConfigImpl());

    protected override TypeSerializer<TimerHeapInternalTimer<long, Tuple2<long, long>>> CreateSerializer() =>
        new TimerSerializer<long, Tuple2<long, long>>(KeySerializer, NamespaceSerializer);

    protected override int ExpectedLength => sizeof(long) + KeySerializer.Length + NamespaceSerializer.Length;

    protected override TimerHeapInternalTimer<long, Tuple2<long, long>>[] GetTestData() =>
    [
        new(42L, 4711L, new Tuple2<long, long>(1000L, 2000L)),
        new(0L, 0L, new Tuple2<long, long>(0L, 0L)),
        new(1L, -1L, new Tuple2<long, long>(1L, -1L)),
        new(-1L, 1L, new Tuple2<long, long>(-1L, 1L)),
        new(long.MaxValue, long.MinValue, new Tuple2<long, long>(long.MaxValue, long.MinValue)),
        new(long.MinValue, long.MaxValue, new Tuple2<long, long>(long.MinValue, long.MaxValue)),
    ];

    /// <summary>Not in Java: both only hold for a timer if they hold for its key and its
    /// namespace.</summary>
    [Fact]
    public void TestLengthAndImmutability()
    {
        AssertSerializer(LongSerializer.Instance, VoidNamespaceSerializer.Instance, 2 * sizeof(long), true);
        AssertSerializer(LongSerializer.Instance, StringSerializer.Instance, -1, true);
        AssertSerializer(StringSerializer.Instance, LongSerializer.Instance, -1, true);
        AssertSerializer(LongSerializer.Instance, NamespaceSerializer, 4 * sizeof(long), false);
        AssertSerializer(NamespaceSerializer, LongSerializer.Instance, 4 * sizeof(long), false);

        static void AssertSerializer<TKey, TNamespace>(
            TypeSerializer<TKey> keySerializer,
            TypeSerializer<TNamespace> namespaceSerializer,
            int length,
            bool isImmutable)
        {
            var serializer = new TimerSerializer<TKey, TNamespace>(keySerializer, namespaceSerializer);
            Assert.Equal(length, serializer.Length);
            Assert.Equal(isImmutable, serializer.IsImmutableType);
        }
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestCopiesOfMutableNamespaces()
    {
        var timer = new TimerHeapInternalTimer<long, Tuple2<long, long>>(1, 2, new(3, 4));

        TimerHeapInternalTimer<long, Tuple2<long, long>> copy = CreateSerializer().Copy(timer);

        Assert.Equal(timer, copy);
        Assert.NotSame(timer.Namespace, copy.Namespace);
    }
}
