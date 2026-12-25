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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Dag;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.Dag;

using Attribute = FlinkNet.Api.Common.Attributes.Attribute;
using SlotSharingGroup = FlinkNet.Api.Common.Operators.SlotSharingGroup;
using Types = FlinkNet.Api.Common.TypeInfo.Types;

public class TransformationTest
{
    private readonly TestTransformation<string> _transformation = NewTransformation("t");

    [Fact]
    public void TestGetNewNodeIdIsThreadSafe()
    {
        const int numThreads = 10;
        const int numIdsPerThread = 100;
        var ids = new int[numThreads][];
        using var startSignal = new ManualResetEventSlim();

        Thread[] threads =
            Enumerable.Range(0, numThreads)
                .Select(
                    i => new Thread(
                        () =>
                        {
                            startSignal.Wait();
                            ids[i] = Enumerable.Range(0, numIdsPerThread)
                                .Select(_ => Transformation.GetNewNodeId())
                                .ToArray();
                        }))
                .ToArray();
        Array.ForEach(threads, thread => thread.Start());
        startSignal.Set();
        Array.ForEach(threads, thread => thread.Join());

        Assert.Equal(numThreads * numIdsPerThread, ids.SelectMany(id => id).Distinct().Count());
    }

    [Fact]
    public void TestIdsAreUnique()
    {
        TestTransformation<string> other = NewTransformation("t");

        Assert.NotEqual(_transformation.Id, other.Id);
        Assert.NotEqual(_transformation, other);
    }

    [Fact]
    public void TestDeclareManagedMemoryUseCase()
    {
        DeclareAtOperatorScope(ManagedMemoryUseCase.Operator, 123);
        DeclareAtSlotScope(ManagedMemoryUseCase.StateBackend);

        Assert.Equal(
            [KeyValuePair.Create(ManagedMemoryUseCase.Operator, 123)],
            _transformation.ManagedMemoryOperatorScopeUseCaseWeights);
        Assert.Equal([ManagedMemoryUseCase.StateBackend], _transformation.ManagedMemorySlotScopeUseCases);
    }

    [Fact]
    public void TestDeclareManagedMemoryOperatorScopeUseCaseFailWrongScope() =>
        Assert.Throws<ArgumentException>(() => DeclareAtOperatorScope(ManagedMemoryUseCase.Python, 123));

    [Fact]
    public void TestDeclareManagedMemoryOperatorScopeUseCaseFailZeroWeight() =>
        Assert.Throws<ArgumentException>(() => DeclareAtOperatorScope(ManagedMemoryUseCase.Operator, 0));

    [Fact]
    public void TestDeclareManagedMemoryOperatorScopeUseCaseFailNegativeWeight() =>
        Assert.Throws<ArgumentException>(() => DeclareAtOperatorScope(ManagedMemoryUseCase.Operator, -1));

    [Fact]
    public void TestDeclareManagedMemorySlotScopeUseCaseFailWrongScope() =>
        Assert.Throws<ArgumentException>(() => DeclareAtSlotScope(ManagedMemoryUseCase.Operator));

    [Fact]
    public void TestDeclareManagedMemoryOperatorScopeUseCaseReturnsPreviousWeight()
    {
        Assert.Null(DeclareAtOperatorScope(ManagedMemoryUseCase.Operator, 123));
        Assert.Equal(123, DeclareAtOperatorScope(ManagedMemoryUseCase.Operator, 4));
        Assert.Equal(
            4, _transformation.ManagedMemoryOperatorScopeUseCaseWeights[ManagedMemoryUseCase.Operator]);
    }

    [Fact]
    public void TestUpdateManagedMemoryStateBackendUseCase()
    {
        DeclareAtSlotScope(ManagedMemoryUseCase.Python);

        _transformation.UpdateStateBackend(true);
        Assert.Equal(
            [ManagedMemoryUseCase.StateBackend, ManagedMemoryUseCase.Python],
            _transformation.ManagedMemorySlotScopeUseCases.Order());

        _transformation.UpdateStateBackend(false);
        Assert.Equal([ManagedMemoryUseCase.Python], _transformation.ManagedMemorySlotScopeUseCases);
    }

    [Theory]
    [InlineData(ManagedMemoryUseCase.Operator, ManagedMemoryUseCases.Scope.Operator)]
    [InlineData(ManagedMemoryUseCase.StateBackend, ManagedMemoryUseCases.Scope.Slot)]
    [InlineData(ManagedMemoryUseCase.Python, ManagedMemoryUseCases.Scope.Slot)]
    public void TestScopeOfUseCase(ManagedMemoryUseCase useCase, ManagedMemoryUseCases.Scope expected) =>
        Assert.Equal(expected, useCase.GetScope());

    [Fact]
    public void TestSetResourcesUseCaseFailNullResources()
    {
        ResourceSpec resourceSpec = ResourceSpec.NewBuilder(1.0, 100).Build();

        Assert.Throws<ArgumentNullException>(() => _transformation.SetResources(null!, resourceSpec));
        Assert.Throws<ArgumentNullException>(() => _transformation.SetResources(resourceSpec, null!));
    }

    [Fact]
    public void TestSetResources()
    {
        ResourceSpec small = ResourceSpec.NewBuilder(1.0, 100).Build();
        ResourceSpec large = ResourceSpec.NewBuilder(2.0, 100).Build();
        Assert.Same(ResourceSpec.Default, _transformation.MinResources);
        Assert.Same(ResourceSpec.Default, _transformation.PreferredResources);

        _transformation.SetResources(small, large);

        Assert.Same(small, _transformation.MinResources);
        Assert.Same(large, _transformation.PreferredResources);
        Assert.Throws<ArgumentException>(() => _transformation.SetResources(large, small));
    }

    [Fact]
    public void TestNameAndDescription()
    {
        _transformation.SetName("other");
        Assert.Equal("other", _transformation.Name);

        Assert.Null(_transformation.Description);
        _transformation.SetDescription("description");
        Assert.Equal("description", _transformation.Description);
        Assert.Throws<ArgumentNullException>(() => _transformation.SetDescription(null!));
        Assert.Throws<ArgumentNullException>(() => NewTransformation(null!));
    }

    [Fact]
    public void TestParallelism()
    {
        Assert.Equal(1, _transformation.Parallelism);
        Assert.True(_transformation.IsParallelismConfigured);

        _transformation.SetParallelism(ExecutionConfig.ParallelismDefault);
        Assert.Equal(ExecutionConfig.ParallelismDefault, _transformation.Parallelism);
        Assert.False(_transformation.IsParallelismConfigured);

        _transformation.SetParallelism(4);
        Assert.Equal(4, _transformation.Parallelism);
        Assert.True(_transformation.IsParallelismConfigured);

        _transformation.SetParallelism(5, false);
        Assert.Equal(5, _transformation.Parallelism);
        Assert.False(_transformation.IsParallelismConfigured);

        Assert.Throws<ArgumentException>(() => _transformation.SetParallelism(0));
    }

    [Theory]
    [InlineData(4, true, true)]
    [InlineData(4, false, false)]
    [InlineData(ExecutionConfig.ParallelismDefault, true, false)]
    public void TestParallelismOfConstructor(int parallelism, bool parallelismConfigured, bool expected)
    {
        var transformation =
            new TestTransformation<string>("t", Types.String, parallelism, parallelismConfigured);

        Assert.Equal(parallelism, transformation.Parallelism);
        Assert.Equal(expected, transformation.IsParallelismConfigured);
    }

    [Fact]
    public void TestMaxParallelism()
    {
        Assert.Equal(-1, _transformation.MaxParallelism);

        _transformation.SetMaxParallelism(32768);

        Assert.Equal(32768, _transformation.MaxParallelism);
        Assert.Throws<ArgumentException>(() => _transformation.SetMaxParallelism(32769));
        Assert.Throws<ArgumentException>(() => _transformation.SetMaxParallelism(0));
    }

    [Fact]
    public void TestUid()
    {
        Assert.Null(_transformation.Uid);
        _transformation.SetUid("my-uid");
        Assert.Equal("my-uid", _transformation.Uid);
    }

    [Fact]
    public void TestUidHash()
    {
        const string hash = "0123456789abcdefABCDEF0123456789";
        Assert.Null(_transformation.UserProvidedNodeHash);

        _transformation.SetUidHash(hash);

        Assert.Equal(hash, _transformation.UserProvidedNodeHash);
        Assert.Throws<ArgumentNullException>(() => _transformation.SetUidHash(null!));
        string[] invalidHashes = ["", hash[1..], hash + "0", hash + "\n", "g" + hash[1..], "٠" + hash[1..]];
        Assert.All(
            invalidHashes,
            invalid => Assert.Throws<ArgumentException>(() => _transformation.SetUidHash(invalid)));
    }

    [Fact]
    public void TestMetricVariables()
    {
        Assert.Null(_transformation.AdditionalMetricVariables);

        TypeInformation<string> outputType =
            _transformation
                .AddMetricVariable("a", "1")
                .AddMetricVariable("b", "2")
                .AddMetricVariable("a", "3")
                .GetOutputType();

        Assert.Same(BasicTypeInfo.StringTypeInfo, outputType);
        Assert.Equal(
            new Dictionary<string, string> { ["a"] = "3", ["b"] = "2" },
            _transformation.AdditionalMetricVariables);
    }

    [Fact]
    public void TestSlotSharingGroup()
    {
        SlotSharingGroup group =
            SlotSharingGroup.NewBuilder("large").SetCpuCores(4).SetTaskHeapMemoryMB(1000).Build();
        Assert.Null(_transformation.SlotSharingGroup);

        _transformation.SetSlotSharingGroup("default");
        Assert.Equal("default", _transformation.SlotSharingGroup!.Name);
        Assert.Null(_transformation.SlotSharingGroup.CpuCores);

        _transformation.SetSlotSharingGroup(group);
        Assert.Same(group, _transformation.SlotSharingGroup);
        Assert.Throws<ArgumentNullException>(() => _transformation.SetSlotSharingGroup((string)null!));
        Assert.Throws<ArgumentNullException>(
            () => _transformation.SetSlotSharingGroup((SlotSharingGroup)null!));
    }

    [Fact]
    public void TestCoLocationGroupKey()
    {
        Assert.Null(_transformation.CoLocationGroupKey);
        _transformation.SetCoLocationGroupKey("key");
        Assert.Equal("key", _transformation.CoLocationGroupKey);
        _transformation.SetCoLocationGroupKey(null);
        Assert.Null(_transformation.CoLocationGroupKey);
    }

    [Fact]
    public void TestBufferTimeout()
    {
        Assert.Equal(-1, _transformation.BufferTimeout);
        _transformation.SetBufferTimeout(0);
        Assert.Equal(0, _transformation.BufferTimeout);
        _transformation.SetBufferTimeout(-1);
        Assert.Equal(-1, _transformation.BufferTimeout);
        Assert.Throws<ArgumentException>(() => _transformation.SetBufferTimeout(-2));
    }

    [Fact]
    public void TestAttribute()
    {
        Assert.False(_transformation.Attribute.IsNoOutputUntilEndOfInput);

        Attribute attribute = new Attribute.Builder().SetNoOutputUntilEndOfInput(true).Build();
        _transformation.SetAttribute(attribute);

        Assert.Same(attribute, _transformation.Attribute);
        Assert.True(_transformation.Attribute.IsNoOutputUntilEndOfInput);
    }

    [Fact]
    public void TestAsyncStateIsNotSupportedByDefault() =>
        Assert.Throws<NotSupportedException>(_transformation.EnableAsyncState);

    [Fact]
    public void TestOutputTypeCannotBeSetAfterUse()
    {
        TypeInformation<Row> type1 = Types.Row(Types.String);
        TypeInformation<Row> type2 = Types.Row(Types.Int);
        var transformation = new TestTransformation<Row>("t", type1, 1);

        transformation.SetOutputType(type2);
        Assert.Same(type2, transformation.GetOutputType());
        Assert.Same(type2, ((Transformation)transformation).GetOutputType());

        Assert.Throws<InvalidOperationException>(() => transformation.SetOutputType(type1));
        Assert.Same(type2, transformation.GetOutputType());
    }

    /// <summary>A missing type can be set later, even after an attempt to use it.</summary>
    [Fact]
    public void TestMissingOutputType()
    {
        var reason = new InvalidTypesException("reason");
        _transformation.SetOutputType(new MissingTypeInfo<string>("MyFunction", reason));

        InvalidTypesException exception =
            Assert.Throws<InvalidTypesException>(() => _transformation.GetOutputType());
        Assert.Contains("'MyFunction'", exception.Message);
        Assert.Same(reason, exception.InnerException);

        _transformation.SetOutputType(BasicTypeInfo.StringTypeInfo);
        Assert.Same(BasicTypeInfo.StringTypeInfo, _transformation.GetOutputType());
    }

    /// <summary>Printing a transformation does not count as use of its type.</summary>
    [Fact]
    public void TestToString()
    {
        Assert.Equal(
            $"TestTransformation{{id={_transformation.Id}, name='t', outputType=String, parallelism=1}}",
            _transformation.ToString());

        _transformation.SetOutputType(new MissingTypeInfo<string>("f"));
        _transformation.SetParallelism(ExecutionConfig.ParallelismDefault);
        Assert.Equal(
            $"TestTransformation{{id={_transformation.Id}, name='t', "
                + "outputType=MissingTypeInfo<f, An unknown error occurred.>, parallelism=-1}",
            _transformation.ToString());
    }

    /// <summary>Each predecessor is asked once, although there are two ways to it.</summary>
    [Fact]
    public void TestTransitivePredecessorsAreComputedOnce()
    {
        TestTransformation<string> middle = NewTransformation("middle", _transformation);
        TestTransformation<string> end = NewTransformation("end", _transformation, middle);

        Assert.Equal([_transformation, middle], end.Inputs);
        Assert.Equal<Transformation>([end, _transformation, middle], end.GetTransitivePredecessors());
        Assert.Equal<Transformation>([middle, _transformation], middle.GetTransitivePredecessors());
        Assert.Same(end.GetTransitivePredecessors(), end.GetTransitivePredecessors());
        Assert.Equal(1, _transformation.NumPredecessorComputations);
    }

    /// <summary>PORT NOTE: Java's hash code depends on the settings.</summary>
    [Fact]
    public void TestSettingsDoNotChangeHashCode()
    {
        var transformations = new Dictionary<Transformation, int> { [_transformation] = 1 };

        _transformation.SetName("other");
        _transformation.SetParallelism(5);
        _transformation.SetBufferTimeout(5);
        _transformation.SetOutputType(new MissingTypeInfo<string>("function"));

        Assert.True(transformations.ContainsKey(_transformation));
    }

    private int? DeclareAtOperatorScope(ManagedMemoryUseCase useCase, int weight) =>
        _transformation.DeclareManagedMemoryUseCaseAtOperatorScope(useCase, weight);

    private void DeclareAtSlotScope(ManagedMemoryUseCase useCase) =>
        _transformation.DeclareManagedMemoryUseCaseAtSlotScope(useCase);

    private static TestTransformation<string> NewTransformation(
        string name, params Transformation[] inputs) =>
        new(name, BasicTypeInfo.StringTypeInfo, 1, true, inputs);

    /// <summary>A test implementation of <see cref="Transformation{T}"/>.</summary>
    private sealed class TestTransformation<T>(
        string name,
        TypeInformation<T> outputType,
        int parallelism,
        bool parallelismConfigured = true,
        params Transformation[] inputs)
        : Transformation<T>(name, outputType, parallelism, parallelismConfigured)
    {
        public int NumPredecessorComputations { get; private set; }

        public override IReadOnlyList<Transformation> Inputs => inputs;

        public void UpdateStateBackend(bool hasStateBackend) =>
            UpdateManagedMemoryStateBackendUseCase(hasStateBackend);

        protected override IReadOnlyList<Transformation> GetTransitivePredecessorsInternal()
        {
            NumPredecessorComputations++;
            return [this, .. inputs.SelectMany(input => input.GetTransitivePredecessors()).Distinct()];
        }
    }
}
