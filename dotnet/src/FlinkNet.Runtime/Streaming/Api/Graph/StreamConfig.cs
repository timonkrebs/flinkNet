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

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Functions;
using FlinkNet.Configuration;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.Util.Config.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Util;
using Attribute = FlinkNet.Api.Common.Attributes.Attribute;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Streaming.Api.Graph;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Internal configuration for a <see cref="IStreamOperator"/>.
///
/// <para>NOTE TO IMPLEMENTERS: Please do not set public ConfigOption to this class. Use the job Configuration
/// instead! See <see cref="CheckpointingOptions.EnableUnaligned"/> for a reference implementation.</para>
///
/// <para>PORT NOTE: in Java, objects such as the operator with its function are serialized. The port keeps
/// them in memory: the configuration gets a copy (see <see cref="InstantiationUtil.Clone{T}"/>), and so does
/// everyone who reads the object. It is therefore visible at once, and several parallel instances of an
/// operator can read the same configuration at the same time. How an operator is connected with others
/// follows with the tasks.</para>
/// </summary>
/// <param name="configuration">The configuration that holds the values.</param>
[Internal]
public class StreamConfig(Configuration configuration)
{
    // ------------------------------------------------------------------------
    //  Config Keys
    // ------------------------------------------------------------------------

    public const string SerializedUdf = "serializedUDF";

    /// <summary>Avoids that the whole <see cref="SerializedUdf"/> has to be read just for its
    /// class.</summary>
    public const string SerializedUdfClass = "serializedUdfClass";

    private static readonly ConfigOption<int> NumberOfOutputsOption =
        ConfigOptions.Key("numberOfOutputs").IntType().DefaultValue(0);

    private static readonly ConfigOption<int> NumberOfNetworkInputsOption =
        ConfigOptions.Key("numberOfNetworkInputs").IntType().DefaultValue(0);

    private static readonly ConfigOption<bool> IsChainedVertexOption =
        ConfigOptions.Key("isChainedSubtask").BooleanType().DefaultValue(false);

    private static readonly ConfigOption<int> ChainIndexOption =
        ConfigOptions.Key("chainIndex").IntType().DefaultValue(0);

    private static readonly ConfigOption<int> VertexIDOption =
        ConfigOptions.Key("vertexID").IntType().DefaultValue(-1);

    private static readonly ConfigOption<bool> ChainEndOption =
        ConfigOptions.Key("chainEnd").BooleanType().DefaultValue(false);

    private static readonly ConfigOption<bool> GraphContainingLoopsOption =
        ConfigOptions.Key("graphContainingLoops").BooleanType().DefaultValue(false);

    private static readonly ConfigOption<bool> StateBackendUseManagedMemoryOption =
        ConfigOptions.Key("statebackend.useManagedMemory")
            .BooleanType()
            .NoDefaultValue()
            .WithDescription("If state backend is specified, whether it uses managed memory.");

    private const string Inputs = "inputs";
    private const string TypeSerializerOut = "typeSerializer_out";
    private const string TypeSerializerSideOutPrefix = "typeSerializer_sideout_";
    private const string OperatorNameKey = "operatorName";
    private const string OperatorIDKey = "operatorID";
    private const string AdditionalMetricVariables = "additionalmetricvariables";
    private const string CheckpointStorage = "checkpointstorage";
    private const string StateBackend = "statebackend";
    private const string TimerServiceProvider = "timerservice";
    private const string StatePartitionerPrefix = "statePartitioner";
    private const string StateKeySerializer = "statekeyser";
    private const string ManagedMemoryFractionPrefix = "managedMemFraction.";
    private const string AttributeKey = "attribute";

    // ------------------------------------------------------------------------
    //  Default Values
    // ------------------------------------------------------------------------

    private const double DefaultManagedMemoryFraction = 0.0;

    // ------------------------------------------------------------------------
    //  Config
    // ------------------------------------------------------------------------

    /// <summary>In order to release memory during processing data, some keys are removed in
    /// <see cref="ClearInitialConfigs"/>. Recording these keys here to prevent they are accessed after
    /// removing.</summary>
    private readonly HashSet<string> _removedKeys = [];

    public Configuration Configuration { get; } = configuration;

    private void SetObject(string key, object? value)
    {
        if (value is null)
        {
            Configuration.RemoveKey(key);
            return;
        }

        try
        {
            Configuration.SetValueInternal(key, InstantiationUtil.Clone(value), false);
        }
        catch (InvalidProgramException e)
        {
            throw new StreamTaskException($"Could not copy object for key {key}.", e);
        }
    }

    private T? GetObject<T>(string key, string failure)
        where T : class
    {
        try
        {
            if (_removedKeys.Contains(key))
            {
                throw new InvalidOperationException($"{key} has been removed.");
            }

            return Configuration.GetRawValue(key) is { } value ? (T)InstantiationUtil.Clone(value) : null;
        }
        catch (Exception e)
        {
            throw new StreamTaskException(failure, e);
        }
    }

    // ------------------------------------------------------------------------
    //  Configured Properties
    // ------------------------------------------------------------------------

    public int VertexID
    {
        get => Configuration.Get(VertexIDOption);
        set => Configuration.Set(VertexIDOption, value);
    }

    /// <summary>Fraction of managed memory reserved for the given use case that this operator should
    /// use.</summary>
    /// <exception cref="ArgumentException">If the fraction is not between 0.0 and 1.0.</exception>
    public void SetManagedMemoryFractionOperatorOfUseCase(
        ManagedMemoryUseCase managedMemoryUseCase, double fraction)
    {
        ConfigOption<double> configOption = GetManagedMemoryFractionConfigOption(managedMemoryUseCase);
        if (fraction is not (>= 0.0 and <= 1.0))
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{configOption.Key} should be in range [0.0, 1.0], but was: {fraction}"),
                nameof(fraction));
        }

        Configuration.Set(configOption, fraction);
    }

    /// <summary>Fraction of total managed memory in the slot that this operator should use for the given use
    /// case.</summary>
    public double GetManagedMemoryFractionOperatorUseCaseOfSlot(
        ManagedMemoryUseCase managedMemoryUseCase,
        Configuration jobConfig,
        Configuration taskManagerConfig) =>
        ManagedMemoryUtils.ConvertToFractionOfSlot(
            managedMemoryUseCase,
            Configuration.Get(GetManagedMemoryFractionConfigOption(managedMemoryUseCase)),
            GetAllManagedMemoryUseCases(),
            jobConfig,
            taskManagerConfig,
            Configuration.TryGet(StateBackendUseManagedMemoryOption, out bool usesManagedMemory)
                ? usesManagedMemory
                : null);

    private static ConfigOption<double> GetManagedMemoryFractionConfigOption(
        ManagedMemoryUseCase managedMemoryUseCase) =>
        ConfigOptions.Key(ManagedMemoryFractionPrefix + managedMemoryUseCase)
            .DoubleType()
            .DefaultValue(DefaultManagedMemoryFraction);

    private HashSet<ManagedMemoryUseCase> GetAllManagedMemoryUseCases() =>
        Enum.GetValues<ManagedMemoryUseCase>()
            .Where(useCase => Configuration.Contains(GetManagedMemoryFractionConfigOption(useCase)))
            .ToHashSet();

    public void SetTypeSerializerOut(TypeSerializer? serializer) => SetObject(TypeSerializerOut, serializer);

    public TypeSerializer<T>? GetTypeSerializerOut<T>() =>
        GetObject<TypeSerializer<T>>(TypeSerializerOut, "Could not instantiate serializer.");

    public void SetTypeSerializerSideOut<T>(OutputTag<T> outputTag, TypeSerializer<T>? serializer) =>
        SetObject(TypeSerializerSideOutPrefix + outputTag.Id, serializer);

    public TypeSerializer<T>? GetTypeSerializerSideOut<T>(OutputTag<T> outputTag)
    {
        ArgumentNullException.ThrowIfNull(outputTag);
        return GetObject<TypeSerializer<T>>(
            TypeSerializerSideOutPrefix + outputTag.Id, "Could not instantiate serializer.");
    }

    public void SetupNetworkInputs(params TypeSerializer[] serializers) =>
        SetInputs([.. serializers.Select((serializer, index) => new NetworkInputConfig(serializer, index))]);

    public void SetInputs(params IInputConfig[] inputs) => SetObject(Inputs, inputs);

    public IInputConfig[] GetInputs() =>
        GetObject<IInputConfig[]>(Inputs, "Could not deserialize inputs") ?? [];

    public TypeSerializer<T> GetTypeSerializerIn<T>(int index)
    {
        IInputConfig[] inputs = GetInputs();
        if (index >= inputs.Length || inputs[index] is not NetworkInputConfig networkInput)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture, $"Input [{index}] was assumed to be network input"));
        }

        return (TypeSerializer<T>)networkInput.TypeSerializer;
    }

    [VisibleForTesting]
    public void SetStreamOperator<TOut>(IStreamOperator<TOut> @operator) =>
        SetStreamOperatorFactory(SimpleOperatorFactory.Of(@operator));

    public void SetStreamOperatorFactory(IStreamOperatorFactory? factory)
    {
        if (factory is not null)
        {
            SetObject(SerializedUdf, factory);
            SetObject(SerializedUdfClass, factory.GetType());
        }
    }

    [VisibleForTesting]
    public IStreamOperator<TOut> GetStreamOperator<TOut>() =>
        GetStreamOperatorFactory<SimpleOperatorFactory<TOut>>()!.Operator;

    /// <summary>Returns a copy of the factory for the operator, which has its own copy of the function, or
    /// null if there is no factory.</summary>
    /// <typeparam name="TFactory">The type of the factory.</typeparam>
    /// <exception cref="StreamTaskException">If the factory can't be copied, or if it has been removed by
    /// <see cref="ClearInitialConfigs"/>.</exception>
    public TFactory? GetStreamOperatorFactory<TFactory>()
        where TFactory : class, IStreamOperatorFactory =>
        GetObject<TFactory>(SerializedUdf, "Cannot instantiate user function.");

    public Type? GetStreamOperatorFactoryClass() =>
        GetObject<Type>(SerializedUdfClass, "Could not instantiate serialized udf class.");

    public int NumberOfNetworkInputs
    {
        get => Configuration.Get(NumberOfNetworkInputsOption);
        set => Configuration.Set(NumberOfNetworkInputsOption, value);
    }

    public int NumberOfOutputs
    {
        get => Configuration.Get(NumberOfOutputsOption);
        set => Configuration.Set(NumberOfOutputsOption, value);
    }

    /// <summary>The ID of the operator.</summary>
    /// <exception cref="InvalidOperationException">If the operator doesn't have an ID yet.</exception>
    public OperatorID OperatorID
    {
        get => new(
            Configuration.GetBytes(OperatorIDKey, null)
                ?? throw new InvalidOperationException("The operator has no ID."));
        set => Configuration.SetBytes(OperatorIDKey, value.GetBytes());
    }

    public string? OperatorName
    {
        get => Configuration.GetString(OperatorNameKey, null);
        set => Configuration.SetString(OperatorNameKey, value!);
    }

    public int ChainIndex
    {
        get => Configuration.Get(ChainIndexOption);
        set => Configuration.Set(ChainIndexOption, value);
    }

    // ------------------------------------------------------------------------
    //  State backend
    // ------------------------------------------------------------------------

    public void SetStateBackend(IStateBackend? backend)
    {
        if (backend is not null)
        {
            SetObject(StateBackend, backend);
            SetStateBackendUsesManagedMemory(backend.UseManagedMemory);
        }
    }

    [VisibleForTesting]
    public void SetStateBackendUsesManagedMemory(bool usesManagedMemory) =>
        Configuration.Set(StateBackendUseManagedMemoryOption, usesManagedMemory);

    public IStateBackend? GetStateBackend() =>
        GetObject<IStateBackend>(StateBackend, "Could not instantiate statehandle provider.");

    public void SetAdditionalMetricVariables(
        IReadOnlyDictionary<string, string>? additionalMetricVariables) =>
        SetObject(AdditionalMetricVariables, additionalMetricVariables?.ToImmutableDictionary());

    public IReadOnlyDictionary<string, string> GetAdditionalMetricVariables() =>
        GetObject<ImmutableDictionary<string, string>>(
            AdditionalMetricVariables, "Could not instantiate additional metric variables.")
            ?? ImmutableDictionary<string, string>.Empty;

    [VisibleForTesting]
    public void SetCheckpointStorage(ICheckpointStorage? storage)
    {
        if (storage is not null)
        {
            SetObject(CheckpointStorage, storage);
        }
    }

    public ICheckpointStorage? GetCheckpointStorage() =>
        GetObject<ICheckpointStorage>(CheckpointStorage, "Could not instantiate checkpoint storage.");

    public void SetTimerServiceProvider(IInternalTimeServiceManager.IProvider? timerServiceProvider)
    {
        if (timerServiceProvider is not null)
        {
            SetObject(TimerServiceProvider, timerServiceProvider);
        }
    }

    public IInternalTimeServiceManager.IProvider? GetTimerServiceProvider() =>
        GetObject<IInternalTimeServiceManager.IProvider>(
            TimerServiceProvider, "Could not instantiate timer service provider.");

    /// <summary>Sets the selector for the key of the records of an input.</summary>
    /// <param name="input">The index of the input, starting with 0.</param>
    /// <param name="partitioner">The selector for the key of a value.</param>
    public void SetStatePartitioner<TIn, TKey>(int input, IKeySelector<TIn, TKey> partitioner) =>
        SetObject(GetStatePartitionerKey(input), new StatePartitioner<TIn, TKey>(partitioner));

    /// <summary>Returns the selector for the key of the records of an input, or null if the input isn't
    /// partitioned by a key.</summary>
    /// <param name="input">The index of the input, starting with 0.</param>
    public StatePartitioner? GetStatePartitioner(int input) =>
        GetObject<StatePartitioner>(
            GetStatePartitionerKey(input), "Could not instantiate state partitioner.");

    private static string GetStatePartitionerKey(int input) =>
        string.Create(CultureInfo.InvariantCulture, $"{StatePartitionerPrefix}{input}");

    public void SetStateKeySerializer(TypeSerializer? serializer) =>
        SetObject(StateKeySerializer, serializer);

    public TypeSerializer? GetStateKeySerializer() =>
        GetObject<TypeSerializer>(
            StateKeySerializer, "Could not instantiate state key serializer from task config.");

    // ------------------------------------------------------------------------
    //  Miscellaneous
    // ------------------------------------------------------------------------

    public void SetChainStart() => Configuration.Set(IsChainedVertexOption, true);

    public bool IsChainStart => Configuration.Get(IsChainedVertexOption);

    public void SetChainEnd() => Configuration.Set(ChainEndOption, true);

    public bool IsChainEnd => Configuration.Get(ChainEndOption);

    public bool IsGraphContainingLoops
    {
        get => Configuration.Get(GraphContainingLoopsOption);
        set => Configuration.Set(GraphContainingLoopsOption, value);
    }

    public void SetAttribute(Attribute? attribute)
    {
        if (attribute is not null)
        {
            SetObject(AttributeKey, attribute);
        }
    }

    public Attribute? GetAttribute() =>
        GetObject<Attribute>(AttributeKey, "Could not instantiate attribute.");

    /// <summary>
    /// In general, we don't clear any configuration. However, the <see cref="SerializedUdf"/> may be very
    /// large when operator includes some large objects, the <see cref="SerializedUdf"/> is used to create a
    /// StreamOperator and usually only needs to be called once. It can be cleared to reduce the memory after
    /// the task is initialized.
    /// </summary>
    public void ClearInitialConfigs()
    {
        _removedKeys.Add(SerializedUdf);
        Configuration.RemoveKey(SerializedUdf);
    }

    public override string ToString()
    {
        var builder = new StringBuilder();
        builder.Append("\n=======================Stream Config=======================");
        CultureInfo culture = CultureInfo.InvariantCulture;
        builder.Append(culture, $"\nNumber of non-chained inputs: {NumberOfNetworkInputs}");
        builder.Append(culture, $"\nNumber of non-chained outputs: {NumberOfOutputs}");
        builder.Append(
            culture, $"\nOperator: {GetStreamOperatorFactoryClass()?.Name.Split('`')[0] ?? "Missing"}");
        return builder.ToString();
    }

    /// <summary>
    /// Requirements of the different inputs of an operator. Each input can have a different requirement. For
    /// all <see cref="Sorted"/> inputs, records are sorted/grouped by key and all records of a given key are
    /// passed to the operator consecutively before moving on to the next group.
    /// </summary>
    public enum InputRequirement
    {
        /// <summary>
        /// Records from all sorted inputs are grouped (sorted) by key and are then fed to the operator one
        /// group at a time. This "zig-zags" between different inputs if records for the same key arrive on
        /// multiple inputs to ensure that the operator sees all records with a key as one consecutive group.
        /// </summary>
        Sorted,

        /// <summary>Records from <see cref="PassThrough"/> inputs are passed to the operator before passing
        /// any records from <see cref="Sorted"/> inputs. There are no guarantees on ordering between and
        /// within the different <see cref="PassThrough"/> inputs.</summary>
        PassThrough,
    }

    /// <summary>Interface representing chained inputs.</summary>
    public interface IInputConfig
    {
    }

    /// <summary>A representation of a Network <see cref="IInputConfig"/>.</summary>
    public class NetworkInputConfig(
        TypeSerializer typeSerializer,
        int inputGateIndex,
        InputRequirement inputRequirement = InputRequirement.PassThrough) : IInputConfig
    {
        public TypeSerializer TypeSerializer { get; } = typeSerializer;

        public int InputGateIndex { get; } = inputGateIndex;

        public InputRequirement InputRequirement { get; } = inputRequirement;
    }

    public static bool RequiresSorting(IInputConfig inputConfig) =>
        inputConfig is NetworkInputConfig { InputRequirement: InputRequirement.Sorted };
}
