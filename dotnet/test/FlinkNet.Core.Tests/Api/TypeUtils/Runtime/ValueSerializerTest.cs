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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests for the <see cref="ValueSerializer{T}"/>.</summary>
public class ValueSerializerTest : ValueSerializerTestBase<StringValue>
{
    protected override TypeSerializer<StringValue> CreateSerializer() => new ValueSerializer<StringValue>();

    protected override int ExpectedLength => -1;

    protected override StringValue[] GetTestData() =>
        [new("a"), new(""), new("bcd"), new(new string('\u4e2d', 200)), new("non-empty")];

    // the serializer leaves the format to the value
    protected override void SerializePrimitive(StringValue value, IDataOutputView output) =>
        value.Write(output);

    /// <summary>A copy is a value that was written and read, so it lacks what is not
    /// written.</summary>
    [Fact]
    public void TestCopyContainsWhatTheValueWrites()
    {
        var serializer = new ValueSerializer<PartlyWrittenValue>();
        var value = new PartlyWrittenValue { Written = 1, NotWritten = 2 };

        PartlyWrittenValue copy = serializer.Copy(value);
        Assert.Equal(1, copy.Written);
        Assert.Equal(0, copy.NotWritten);

        var reuse = new PartlyWrittenValue { Written = 3, NotWritten = 4 };
        Assert.Same(reuse, serializer.Copy(value, reuse));
        Assert.Equal(1, reuse.Written);
        Assert.Equal(4, reuse.NotWritten);
        Assert.Equal(2, value.NotWritten);
    }

    /// <summary>Kryo, which Java copies with, returns null for null.</summary>
    [Fact]
    public void TestCopyOfNull()
    {
        var serializer = new ValueSerializer<StringValue>();
        Assert.Null(serializer.Copy(null!));
        var reuse = new StringValue("unchanged");
        Assert.Null(serializer.Copy(null!, reuse));
        Assert.Equal("unchanged", reuse.GetValue());
    }

    /// <summary>A value that cannot be written leaves nothing behind for the next copy.</summary>
    [Fact]
    public void TestCopyAfterAFailure()
    {
        var serializer = new ValueSerializer<PartlyWrittenValue>();
        Assert.Throws<InvalidOperationException>(
            () => serializer.Copy(new PartlyWrittenValue { Written = 5, Fail = true }));
        Assert.Equal(6, serializer.Copy(new PartlyWrittenValue { Written = 6 }).Written);
    }

    /// <summary>The buffer for copying is longer than the value, but what follows the value does
    /// not belong to it.</summary>
    [Fact]
    public void TestCopyOfAValueThatReadsMoreThanItWrites()
    {
        var serializer = new ValueSerializer<GreedyValue>();
        Assert.Throws<EndOfStreamException>(() => serializer.Copy(new GreedyValue()));
    }

    /// <summary>The serializer has state for copying, so threads need their own one.</summary>
    [Fact]
    public void TestDuplicateIsANewSerializer()
    {
        var serializer = new ValueSerializer<StringValue>();
        TypeSerializer<StringValue> duplicate = serializer.Duplicate();
        Assert.NotSame(serializer, duplicate);
        Assert.Equal(serializer, duplicate);
        Assert.Equal(serializer.GetHashCode(), duplicate.GetHashCode());
    }

    [Fact]
    public void TestEquality()
    {
        Assert.Equal(new ValueSerializer<StringValue>(), new ValueSerializer<StringValue>());
        Assert.False(new ValueSerializer<StringValue>().Equals(new ValueSerializer<IntValue>()));
        Assert.False(new ValueSerializer<StringValue>().Equals(new CopyableValueSerializer<StringValue>()));
    }

    private sealed class PartlyWrittenValue : IValue
    {
        public int Written { get; set; }

        public int NotWritten { get; set; }

        public bool Fail { get; set; }

        public void Write(IDataOutputView output)
        {
            output.WriteInt(Written);
            if (Fail)
            {
                throw new InvalidOperationException("fails after the first field");
            }
        }

        public void Read(IDataInputView input) => Written = input.ReadInt();
    }

    private sealed class GreedyValue : IValue
    {
        public void Write(IDataOutputView output) => output.WriteInt(1);

        public void Read(IDataInputView input) => input.ReadLong();
    }
}
