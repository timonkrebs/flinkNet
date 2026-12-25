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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for the <see cref="InstantiationUtil"/>.</summary>
public class InstantiationUtilTest
{
    public static TheoryData<Type> Types => new()
    {
        typeof(int),
        typeof(string[]),
        typeof(int[,]),
        typeof(List<string>),
        typeof(Dictionary<string, List<int>>),
        typeof(List<int>[]),
        typeof(IntSerializer.IntSerializerSnapshot),
        typeof(ListSerializerSnapshot<string>),
        typeof(MapSerializerSnapshot<string, List<long>>),
        typeof(InstantiationUtilTest),
    };

    /// <summary>Persisted names must not carry assembly versions (a newer-written name would not
    /// bind on an older build) yet must resolve back to the same type.</summary>
    [Theory]
    [MemberData(nameof(Types))]
    public void TestPortableNameIsVersionFreeAndResolves(Type type)
    {
        string name = InstantiationUtil.GetPortableTypeName(type);

        Assert.DoesNotContain("Version=", name);
        Assert.DoesNotContain("PublicKeyToken=", name);
        Assert.DoesNotContain("Culture=", name);
        Assert.Equal(type, Type.GetType(name, throwOnError: true));
    }

    [Fact]
    public void TestWriteAndResolveRoundTrip()
    {
        var output = new DataOutputSerializer(128);
        InstantiationUtil.WriteTypeName(output, typeof(Dictionary<string, int[]>));

        Type resolved = InstantiationUtil.ResolveTypeByName(
            new DataInputDeserializer(output.GetCopyOfBuffer()));
        Assert.Equal(typeof(Dictionary<string, int[]>), resolved);
    }

    /// <summary>Names carrying full assembly identities still resolve.</summary>
    [Fact]
    public void TestResolvesFullAssemblyQualifiedNames()
    {
        var output = new DataOutputSerializer(256);
        output.WriteUTF(typeof(List<string>).AssemblyQualifiedName!);

        Assert.Equal(
            typeof(List<string>),
            InstantiationUtil.ResolveTypeByName(new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    [Fact]
    public void TestUnknownTypeIsAnIOException()
    {
        var output = new DataOutputSerializer(64);
        output.WriteUTF("No.Such.Type, No.Such.Assembly");

        Assert.Throws<IOException>(
            () => InstantiationUtil.ResolveTypeByName(new DataInputDeserializer(output.GetCopyOfBuffer())));
    }

    [Fact]
    public void TestCheckTypeName()
    {
        var output = new DataOutputSerializer(128);
        InstantiationUtil.WriteTypeName(output, typeof(List<string>));
        byte[] name = output.GetCopyOfBuffer();

        InstantiationUtil.CheckTypeName(new DataInputDeserializer(name), typeof(List<string>));

        Exception error = Assert.Throws<IOException>(
            () => InstantiationUtil.CheckTypeName(new DataInputDeserializer(name), typeof(List<int>)));
        Assert.Contains(typeof(List<string>).ToString(), error.Message);
        Assert.Contains(typeof(List<int>).ToString(), error.Message);
    }

    /// <summary>The versioned snapshot envelope persists the portable name.</summary>
    [Fact]
    public void TestVersionedSnapshotPersistsPortableName()
    {
        var output = new DataOutputSerializer(256);
        TypeSerializerSnapshot.WriteVersionedSnapshot(
            output, new ListSerializer<string>(StringSerializer.Instance).SnapshotConfiguration());

        string className = new DataInputDeserializer(output.GetCopyOfBuffer()).ReadUTF();
        Assert.Equal(
            InstantiationUtil.GetPortableTypeName(typeof(ListSerializerSnapshot<string>)), className);
    }

    [Fact]
    public void TestInstantiation()
    {
        Assert.IsType<StringValue>(Instantiate<StringValue>(typeof(StringValue)));
        Assert.IsType<StringValue>(Instantiate<IValue>(typeof(StringValue)));
        Assert.IsType<Internal>(Instantiate<object>(typeof(Internal)));
    }

    [Fact]
    public void TestInstantiationOfUnknownClass()
    {
        // the name lacks the assembly
        var e = Assert.Throws<FlinkException>(
            () => InstantiationUtil.Instantiate<object>(typeof(InstantiationUtilTest).FullName!));

        Assert.StartsWith(
            "Could not instantiate class 'FlinkNet.Tests.Util.InstantiationUtilTest' of type "
                + "'System.Object'. Please make sure that the name includes the assembly",
            e.Message);
        Assert.IsType<IOException>(e.InnerException);
    }

    [Fact]
    public void TestInstantiationOfOtherType()
    {
        var e = Assert.Throws<InvalidCastException>(() => Instantiate<IValue>(typeof(Internal)));

        Assert.Equal(
            $"The class '{typeof(Internal)}' is not a subclass of 'FlinkNet.Types.IValue' as is required.",
            e.Message);
    }

    [Theory]
    [InlineData(typeof(IValue))]
    [InlineData(typeof(TypeSerializerSnapshot))]
    [InlineData(typeof(WithoutDefaultConstructor))]
    [InlineData(typeof(WithPrivateConstructor))]
    [InlineData(typeof(List<>))]
    public void TestNotInstantiable(Type type)
    {
        var e = Assert.Throws<InvalidOperationException>(() => Instantiate<object>(type));

        Assert.StartsWith($"The class '{type}' is not instantiable: ", e.Message);
    }

    [Fact]
    public void TestInstantiationWithFailingConstructor()
    {
        var e = Assert.Throws<InvalidOperationException>(() => Instantiate<object>(typeof(Failing)));

        Assert.Equal(
            $"Could not instantiate type '{typeof(Failing)}'. Most likely the constructor (or a member "
                + "variable initialization) threw an exception: no luck",
            e.Message);
        Assert.IsType<ArgumentException>(e.InnerException);
    }

    private static T Instantiate<T>(Type type) =>
        InstantiationUtil.Instantiate<T>(InstantiationUtil.GetPortableTypeName(type));

    internal class Internal;

    private class WithoutDefaultConstructor(int number)
    {
        public int Number => number;
    }

    private class WithPrivateConstructor
    {
        private WithPrivateConstructor()
        {
        }
    }

    private class Failing
    {
        public Failing() => throw new ArgumentException("no luck");
    }
}
