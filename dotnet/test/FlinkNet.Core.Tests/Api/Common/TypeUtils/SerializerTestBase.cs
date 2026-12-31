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

using System.Collections.Concurrent;
using System.Diagnostics;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Util;
using Xunit;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Abstract test base for serializers (port of Flink's <c>SerializerTestBase</c>).
/// </summary>
public abstract class SerializerTestBase<T>
{
    protected abstract TypeSerializer<T> CreateSerializer();

    protected abstract int ExpectedLength { get; }

    protected abstract T[] GetTestData();

    protected virtual bool DeepEquals(T expected, T actual) =>
        EqualityComparer<T>.Default.Equals(expected, actual);

    private protected void AssertDeepEquals(T expected, T actual, string subject)
    {
        if (!DeepEquals(expected, actual))
        {
            Assert.Fail($"{subject} is {actual} instead of {expected}.");
        }
    }

    /// <summary>Whether <see cref="TypeSerializer{T}.CreateInstance"/> can return null.</summary>
    protected virtual bool AllowNullInstances => false;

    /// <summary>Whether a value can be the key of a state.</summary>
    protected virtual bool CanBeKey(T datum) => true;

    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestInstantiate()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T instance = serializer.CreateInstance();
        if (default(T) is null && !AllowNullInstances)
        {
            Assert.NotNull(instance);
        }
    }

    /// <summary>Restoring a snapshot instantiates its class reflectively.</summary>
    [Fact]
    public void TestConfigSnapshotInstantiation()
    {
        TypeSerializerSnapshot<T> configSnapshot = CreateSerializer().SnapshotConfiguration();
        Assert.NotNull(Activator.CreateInstance(configSnapshot.GetType()));
    }

    [Fact]
    public void TestSnapshotConfigurationAndReconfigure()
    {
        TypeSerializer<T> serializer = CreateSerializer();

        var output = new DataOutputSerializer(64);
        TypeSerializerSnapshotSerializationUtil.WriteSerializerSnapshot(
            output, serializer.SnapshotConfiguration());
        var restoredConfig =
            (TypeSerializerSnapshot<T>)TypeSerializerSnapshotSerializationUtil.ReadSerializerSnapshot(
                new DataInputDeserializer(output.GetCopyOfBuffer()));

        TypeSerializerSchemaCompatibility<T> strategy =
            CreateSerializer().SnapshotConfiguration().ResolveSchemaCompatibility(restoredConfig);
        TypeSerializer<T> restoredSerializer =
            strategy.IsCompatibleAsIs() ? restoredConfig.RestoreSerializer()
            : strategy.IsCompatibleWithReconfiguredSerializer() ? strategy.GetReconfiguredSerializer()
            : throw new InvalidOperationException("Unable to restore serializer with " + strategy);
        Assert.Equal(serializer.GetType(), restoredSerializer.GetType());
    }

    [Fact]
    public void TestGetLength()
    {
        Assert.Equal(ExpectedLength, CreateSerializer().Length);
    }

    [Fact]
    public void TestCopy()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        foreach (T datum in GetTestData())
        {
            T copy = serializer.Copy(datum);
            AssertDeepEquals(datum, copy, "The copy");
        }
    }

    /// <summary>Copies of a mutable type must not share an instance: later copies would
    /// overwrite the earlier ones.</summary>
    [Fact]
    public void TestCopyIndependently()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T[] originalData = GetTestData();
        var copiedData = new List<T>(originalData.Length);
        foreach (T datum in originalData)
        {
            copiedData.Add(serializer.Copy(datum, serializer.CreateInstance()));
        }

        for (int i = 0; i < originalData.Length; i++)
        {
            AssertDeepEquals(originalData[i], copiedData[i], "The copy");
        }
    }

    [Fact]
    public void TestCopyWithReuse()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T reuse = serializer.CreateInstance();
        foreach (T datum in GetTestData())
        {
            T copy = serializer.Copy(datum, reuse);
            AssertDeepEquals(datum, copy, "The copy");
            reuse = copy;
        }
    }

    [Fact]
    public void TestSerializeIndividually()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        foreach (T datum in GetTestData())
        {
            var output = new DataOutputSerializer(32);
            serializer.Serialize(datum, output);
            var input = new DataInputDeserializer(output.GetCopyOfBuffer());
            T deserialized = serializer.Deserialize(input);
            AssertDeepEquals(datum, deserialized, "The deserialized value");
            Assert.Equal(0, input.Available);
        }
    }

    /// <summary>Not in Java: the key of a state has to be equal to itself after it has been
    /// restored.</summary>
    [Fact]
    public void TestRestoredKey()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        ContentEqualityComparer<T> comparer = ContentEqualityComparer<T>.Default;
        foreach (T datum in GetTestData())
        {
            if (!CanBeKey(datum))
            {
                Assert.Throws<InvalidProgramException>(() => comparer.GetHashCode(datum));
                continue;
            }
            var output = new DataOutputSerializer(64);
            serializer.Serialize(datum, output);
            T restored = serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));
            Assert.True(comparer.Equals(datum, restored));
            Assert.True(comparer.Equals(restored, datum));
            Assert.Equal(comparer.GetHashCode(datum), comparer.GetHashCode(restored));
        }
    }

    [Fact]
    public void TestSerializeIndividuallyWithReuse()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T reuse = serializer.CreateInstance();
        foreach (T datum in GetTestData())
        {
            var output = new DataOutputSerializer(32);
            serializer.Serialize(datum, output);
            var input = new DataInputDeserializer(output.GetCopyOfBuffer());
            T deserialized = serializer.Deserialize(reuse, input);
            AssertDeepEquals(datum, deserialized, "The deserialized value");
            Assert.Equal(0, input.Available);
            reuse = deserialized;
        }
    }

    [Fact]
    public void TestSerializeAsSequence()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T[] data = GetTestData();

        var output = new DataOutputSerializer(64);
        foreach (T datum in data)
        {
            serializer.Serialize(datum, output);
        }

        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        foreach (T datum in data)
        {
            T deserialized = serializer.Deserialize(input);
            AssertDeepEquals(datum, deserialized, "The deserialized value");
        }
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestSerializeAsSequenceWithReuse()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T[] data = GetTestData();

        var output = new DataOutputSerializer(64);
        foreach (T datum in data)
        {
            serializer.Serialize(datum, output);
        }

        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        T reuse = serializer.CreateInstance();
        foreach (T datum in data)
        {
            T deserialized = serializer.Deserialize(reuse, input);
            AssertDeepEquals(datum, deserialized, "The deserialized value");
            reuse = deserialized;
        }
        Assert.Equal(0, input.Available);
    }

    [Fact]
    public void TestSerializedCopy()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        T[] data = GetTestData();

        var source = new DataOutputSerializer(64);
        foreach (T datum in data)
        {
            serializer.Serialize(datum, source);
        }

        var copyTarget = new DataOutputSerializer(64);
        var copySource = new DataInputDeserializer(source.GetCopyOfBuffer());
        for (int i = 0; i < data.Length; i++)
        {
            serializer.Copy(copySource, copyTarget);
        }
        Assert.Equal(0, copySource.Available);
        Assert.Equal(source.GetCopyOfBuffer(), copyTarget.GetCopyOfBuffer());
    }

    [Fact]
    public void TestFixedLengthMatchesSerializedSize()
    {
        TypeSerializer<T> serializer = CreateSerializer();
        if (serializer.Length < 0)
        {
            return;
        }
        foreach (T datum in GetTestData())
        {
            var output = new DataOutputSerializer(16);
            serializer.Serialize(datum, output);
            Assert.Equal(serializer.Length, output.Length);
        }
    }

    /// <summary>A serializer either rejects null, or it can also read and copy it.</summary>
    [Fact]
    public virtual void TestNullability() => NullableSerializer.CheckIfNullSupported(CreateSerializer());

    /// <summary>Each thread uses its own duplicate, which must not share any state with the others.</summary>
    [Fact]
    public void TestDuplicate()
    {
        const int numThreads = 10;
        TypeSerializer<T> serializer = CreateSerializer();
        T[] testData = GetTestData();
        Assert.Equal(serializer, serializer.Duplicate());

        using var startBarrier = new Barrier(numThreads);
        var failures = new ConcurrentQueue<Exception>();
        var threads = new Thread[numThreads];
        for (int i = 0; i < numThreads; i++)
        {
            TypeSerializer<T> duplicate = serializer.Duplicate();
            threads[i] = new Thread(() =>
            {
                startBarrier.SignalAndWait();
                try
                {
                    SerializeAndCopy(duplicate, testData, TimeSpan.FromMilliseconds(30));
                }
                catch (Exception e)
                {
                    failures.Enqueue(e);
                }
            });
            threads[i].Start();
        }

        Array.ForEach(threads, thread => thread.Join());
        Assert.Empty(failures);
    }

    private void SerializeAndCopy(TypeSerializer<T> serializer, T[] testData, TimeSpan duration)
    {
        var output = new DataOutputSerializer(128);
        var input = new DataInputDeserializer();
        var stopwatch = Stopwatch.StartNew();
        do
        {
            foreach (T datum in testData)
            {
                serializer.Serialize(datum, output);
                input.SetBuffer(output.GetSharedBuffer(), 0, output.Length);
                T copy = serializer.Copy(serializer.Deserialize(input));
                AssertDeepEquals(datum, copy, "The copy of the deserialized value");
                output.Clear();
            }
        }
        while (stopwatch.Elapsed < duration);
    }
}
