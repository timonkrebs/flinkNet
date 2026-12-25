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

using System.Text;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

/// <summary>
/// Tests for <see cref="RowFieldExtractorSchema"/>.
///
/// <para>PORT NOTE: Java also tests that the schema can be serialized with Java serialization.</para>
/// </summary>
public class RowFieldExtractorSchemaTest
{
    [Fact]
    public void TestSerializeByteArrayField()
    {
        var schema = new RowFieldExtractorSchema(0);
        byte[] value = Encoding.UTF8.GetBytes("test-value");

        Assert.Equal(value, schema.Serialize(Row.Of(value, 123)));
        Assert.Equal(value, new RowFieldExtractorSchema(1).Serialize(Row.Of(123, value)));
    }

    [Fact]
    public void TestSerializeNonByteArrayFieldThrowsException()
    {
        var schema = new RowFieldExtractorSchema(1);
        Row row = Row.Of("key", 42); // field 1 is int, not byte[]

        var e = Assert.Throws<ArgumentException>(() => schema.Serialize(row));
        Assert.Equal("Field at index 1 must be of type byte[], but was System.Int32", e.Message);
    }

    [Fact]
    public void TestSerializeNullRow() => Assert.Empty(new RowFieldExtractorSchema(0).Serialize(null));

    [Fact]
    public void TestSerializeNullField() =>
        Assert.Empty(new RowFieldExtractorSchema(0).Serialize(Row.Of(null, "value")));

    [Fact]
    public void TestSerializeOutOfBoundsIndex()
    {
        Row row = Row.Of("field0", "field1");

        var e = Assert.Throws<ArgumentException>(() => new RowFieldExtractorSchema(5).Serialize(row));
        Assert.Equal("Cannot access field 5 in Row with arity 2", e.Message);
        Assert.Throws<ArgumentException>(() => new RowFieldExtractorSchema(2).Serialize(row));
    }

    [Fact]
    public void TestNegativeFieldIndexThrowsException()
    {
        var e = Assert.Throws<ArgumentException>(() => new RowFieldExtractorSchema(-1));
        Assert.Equal("Field index must be non-negative, got: -1", e.Message);
    }

    [Fact]
    public void TestEquals()
    {
        var schema1 = new RowFieldExtractorSchema(1);
        var schema2 = new RowFieldExtractorSchema(1);
        var schema3 = new RowFieldExtractorSchema(2);

        Assert.Equal(schema1, schema2);
        Assert.NotEqual(schema1, schema3);
        Assert.False(schema1.Equals(null));
        Assert.False(schema1.Equals(new Subclass()));
    }

    [Fact]
    public void TestHashCode()
    {
        var schema1 = new RowFieldExtractorSchema(1);
        var schema2 = new RowFieldExtractorSchema(1);
        Assert.Equal(schema1.GetHashCode(), schema2.GetHashCode());
    }

    // --- not in the Java test ---

    [Fact]
    public void TestSubclass()
    {
        ISerializationSchema<Row> schema = new Subclass();
        Assert.Equal([1, 1], schema.Serialize(Row.Of(1, new byte[] { 1 })));
    }

    private sealed class Subclass() : RowFieldExtractorSchema(1)
    {
        public override byte[] Serialize(Row? element) => [.. base.Serialize(element), 1];
    }
}
