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

using FlinkNet.Streaming.Runtime.StreamRecords;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.StreamRecords;

/// <summary>Tests for <see cref="StreamRecord{T}"/>.</summary>
public class StreamRecordTest
{
    [Fact]
    public void TestWithNoTimestamp()
    {
        var record = new StreamRecord<string>("test");

        Assert.True(record.IsRecord);
        Assert.False(record.IsWatermark);

        Assert.False(record.HasTimestamp);
        Assert.Equal("test", record.Value);

        // for now, the "no timestamp case" returns long.MinValue
        Assert.Equal(long.MinValue, record.Timestamp);

        Assert.NotNull(record.ToString());
        Assert.Equal(new StreamRecord<string>("test").GetHashCode(), record.GetHashCode());
        Assert.Equal(new StreamRecord<string>("test"), record);
        Assert.Same(record, record.AsRecord<string>());

        Assert.Throws<InvalidCastException>(record.AsWatermark);
    }

    [Fact]
    public void TestWithTimestamp()
    {
        var record = new StreamRecord<string>("foo", 42);

        Assert.True(record.IsRecord);
        Assert.False(record.IsWatermark);

        Assert.True(record.HasTimestamp);
        Assert.Equal(42L, record.Timestamp);

        Assert.Equal("foo", record.Value);

        Assert.NotNull(record.ToString());

        Assert.Equal(new StreamRecord<string>("foo", 42).GetHashCode(), record.GetHashCode());
        Assert.NotEqual(new StreamRecord<string>("foo").GetHashCode(), record.GetHashCode());

        Assert.Equal(new StreamRecord<string>("foo", 42), record);
        Assert.NotEqual(new StreamRecord<string>("foo"), record);
        Assert.Same(record, record.AsRecord<string>());

        Assert.Throws<InvalidCastException>(record.AsWatermark);
    }

    [Fact]
    public void TestAllowedTimestampRange()
    {
        Assert.Equal(0, new StreamRecord<string>("test", 0).Timestamp);
        Assert.Equal(-1L, new StreamRecord<string>("test", -1).Timestamp);
        Assert.Equal(1, new StreamRecord<string>("test", 1).Timestamp);
        Assert.Equal(long.MinValue, new StreamRecord<string>("test", long.MinValue).Timestamp);
        Assert.Equal(long.MaxValue, new StreamRecord<string>("test", long.MaxValue).Timestamp);
    }

    /// <summary>In Java, the new value can have another type. Here, it goes to another record
    /// then.</summary>
    [Fact]
    public void TestReplacePreservesTimestamp()
    {
        var recNoTimestamp = new StreamRecord<string>("o sole mio");
        Assert.False(recNoTimestamp.Replace("17").HasTimestamp);
        var target = new StreamRecord<int>(1, 5);
        Assert.Equal(new StreamRecord<int>(17), recNoTimestamp.CopyTo(17, target));

        var recWithTimestamp = new StreamRecord<string>("la dolce vita", 99);
        Assert.Same(recWithTimestamp, recWithTimestamp.Replace("17"));
        Assert.Equal(new StreamRecord<string>("17", 99), recWithTimestamp);
        Assert.Same(target, recWithTimestamp.CopyTo(17, target));
        Assert.True(target.HasTimestamp);
        Assert.Equal(99L, target.Timestamp);
        Assert.Equal(17, target.Value);
    }

    [Fact]
    public void TestReplaceWithTimestampOverridesTimestamp()
    {
        var record = new StreamRecord<string>("la divina comedia");
        Assert.False(record.HasTimestamp);

        StreamRecord<string> newRecord = record.Replace("3.14", 123);
        Assert.True(newRecord.HasTimestamp);
        Assert.Equal(123L, newRecord.Timestamp);
        Assert.Equal("3.14", newRecord.Value);
    }

    [Fact]
    public void TestCopy()
    {
        var recNoTimestamp = new StreamRecord<string>("test");
        StreamRecord<string> recNoTimestampCopy = recNoTimestamp.Copy("test");
        Assert.Equal(recNoTimestamp, recNoTimestampCopy);

        var recWithTimestamp = new StreamRecord<string>("test", 99);
        StreamRecord<string> recWithTimestampCopy = recWithTimestamp.Copy("test");
        Assert.Equal(recWithTimestamp, recWithTimestampCopy);
    }

    [Fact]
    public void TestCopyTo()
    {
        var recNoTimestamp = new StreamRecord<string>("test");
        var recNoTimestampCopy = new StreamRecord<string>("");
        recNoTimestamp.CopyTo("test", recNoTimestampCopy);
        Assert.Equal(recNoTimestamp, recNoTimestampCopy);

        var recWithTimestamp = new StreamRecord<string>("test", 99);
        var recWithTimestampCopy = new StreamRecord<string>("");
        recWithTimestamp.CopyTo("test", recWithTimestampCopy);
        Assert.Equal(recWithTimestamp, recWithTimestampCopy);
    }

    [Fact]
    public void TestSetAndEraseTimestamps()
    {
        var rec = new StreamRecord<string>("hello");
        Assert.False(rec.HasTimestamp);

        rec.SetTimestamp(13456L);
        Assert.True(rec.HasTimestamp);
        Assert.Equal(13456L, rec.Timestamp);

        rec.EraseTimestamp();
        Assert.False(rec.HasTimestamp);
    }

    /// <summary>Not in Java: the parts of a record that don't depend on its type.</summary>
    [Fact]
    public void TestWithoutType()
    {
        StreamRecord record = new StreamRecord<int>(5, 7);
        Assert.Equal(5, record.UntypedValue);
        Assert.Equal(7, record.Timestamp);
        Assert.Equal("Record @ 7 : 5", record.ToString());
        Assert.Equal("Record @ (undef) : 5", new StreamRecord<int>(5).ToString());
        Assert.Throws<InvalidCastException>(() => record.AsRecord<long>());
        Assert.NotEqual((object)new StreamRecord<long>(5, 7), record);
    }
}
