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

using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Types;

/// <summary>Tests for <see cref="NullKeyFieldException"/> and
/// <see cref="KeyFieldOutOfBoundsException"/>.</summary>
public class KeyFieldExceptionsTest
{
    [Fact]
    public void TestNullKeyField()
    {
        const string message = "Field 3 is null, but expected to hold a key.";
        var fromNullField = new NullKeyFieldException(new NullFieldException(3));

        Assert.Equal((3, message), (fromNullField.FieldNumber, fromNullField.Message));
        Assert.Equal(message, new NullKeyFieldException(3).Message);
        Assert.Equal(-1, new NullKeyFieldException().FieldNumber);
        Assert.Equal(-1, new NullKeyFieldException("message").FieldNumber);
    }

    [Fact]
    public void TestKeyFieldOutOfBounds()
    {
        const string message = "Field 3 is accessed for a key, but out of bounds in the record.";
        var cause = new IndexOutOfRangeException();
        var withCause = new KeyFieldOutOfBoundsException(3, cause);

        Assert.Equal((3, message), (withCause.FieldNumber, withCause.Message));
        Assert.Same(cause, withCause.InnerException);
        Assert.Equal(message, new KeyFieldOutOfBoundsException(3).Message);
        Assert.Equal(-1, new KeyFieldOutOfBoundsException().FieldNumber);
        Assert.Equal(-1, new KeyFieldOutOfBoundsException("message").FieldNumber);
    }
}
