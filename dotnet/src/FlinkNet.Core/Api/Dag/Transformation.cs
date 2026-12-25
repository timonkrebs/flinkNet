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

using System.Globalization;
using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Operators.Util;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.Dag;

// inside the namespace, so that they hide System.Attribute and FlinkNet.Api.Common.SlotSharingGroup
using Attribute = FlinkNet.Api.Common.Attributes.Attribute;
using SlotSharingGroup = FlinkNet.Api.Common.Operators.SlotSharingGroup;

/// <summary>
/// Non-generic base of <see cref="Transformation{T}"/>, with everything that does not depend on the type of
/// the elements. See there for the documentation.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>Transformation&lt;?&gt;</c>, for example in
/// <see cref="Inputs"/>.</para>
/// </summary>
[Internal]
public abstract class Transformation
{
    // Has to be equal to StreamGraphGenerator.UPPER_BOUND_MAX_PARALLELISM
    public const int UpperBoundMaxParallelism = 1 << 15;

    // This is used to assign a unique ID to every Transformation
    private static int _idCounter;

    private readonly Dictionary<ManagedMemoryUseCase, int> _managedMemoryOperatorScopeUseCaseWeights = [];

    private readonly HashSet<ManagedMemoryUseCase> _managedMemorySlotScopeUseCases = [];

    private Dictionary<string, string>? _additionalMetricVariables;

    private IReadOnlyList<Transformation>? _transitivePredecessors;

    private protected Transformation(string name, int parallelism, bool parallelismConfigured)
    {
        ArgumentNullException.ThrowIfNull(name);
        Id = GetNewNodeId();
        Name = name;
        Parallelism = parallelism;
        IsParallelismConfigured = parallelismConfigured && parallelism != ExecutionConfig.ParallelismDefault;
    }

    public static int GetNewNodeId() => Interlocked.Increment(ref _idCounter);

    /// <summary>The unique ID of this <see cref="Transformation"/>.</summary>
    public int Id { get; }

    /// <summary>The name of this <see cref="Transformation"/>.</summary>
    public string Name { get; private set; }

    /// <summary>The description of this <see cref="Transformation"/>, or null if none is set.</summary>
    public string? Description { get; private set; }

    /// <summary>The parallelism of this <see cref="Transformation"/>.</summary>
    public int Parallelism { get; private set; }

    /// <summary>If true, the parallelism of the transformation is explicitly set and should be respected.
    /// Otherwise the parallelism can be changed at runtime.</summary>
    public bool IsParallelismConfigured { get; private set; }

    /// <summary>The maximum parallelism for this stream transformation. It defines the upper limit for
    /// dynamic scaling and the number of key groups used for partitioned state. It is -1 if none is
    /// set.</summary>
    public int MaxParallelism { get; private set; } = -1;

    /// <summary>The minimum resources for this stream transformation. It defines the lower limit for dynamic
    /// resources resize in future plan.</summary>
    public ResourceSpec MinResources { get; private set; } = ResourceSpec.Default;

    /// <summary>The preferred resources for this stream transformation. It defines the upper limit for
    /// dynamic resource resize in future plan.</summary>
    public ResourceSpec PreferredResources { get; private set; } = ResourceSpec.Default;

    /// <summary>
    /// The operator scope use cases that this transformation needs managed memory for, and the
    /// use-case-specific weights for this transformation. Managed memory reserved for a use case will be
    /// shared by all the declaring transformations within a slot according to this weight. Check the
    /// individual <see cref="ManagedMemoryUseCase"/> for the specific weight definition.
    /// </summary>
    public IReadOnlyDictionary<ManagedMemoryUseCase, int> ManagedMemoryOperatorScopeUseCaseWeights =>
        _managedMemoryOperatorScopeUseCaseWeights.AsReadOnly();

    /// <summary>Slot scope use cases that this transformation needs managed memory for.</summary>
    public IReadOnlySet<ManagedMemoryUseCase> ManagedMemorySlotScopeUseCases =>
        _managedMemorySlotScopeUseCases;

    /// <summary>The user provided hash, or null if none is set. See <see cref="SetUidHash"/>.</summary>
    public string? UserProvidedNodeHash { get; private set; }

    /// <summary>
    /// The unique user-specified ID of this transformation, or null if none is set. This is used to assign
    /// the same operator ID across job restarts. There is also the automatically generated
    /// <see cref="Id"/>, which is assigned from a static counter and independent from this.
    /// </summary>
    public string? Uid { get; private set; }

    /// <summary>Additional variables that will be added to scope of the metrics reported from this
    /// <see cref="Transformation"/>, or null if there are none.</summary>
    public IReadOnlyDictionary<string, string>? AdditionalMetricVariables => _additionalMetricVariables;

    /// <summary>The slot sharing group of this transformation, or null if none is set. See
    /// <see cref="SetSlotSharingGroup(SlotSharingGroup)"/>.</summary>
    public SlotSharingGroup? SlotSharingGroup { get; private set; }

    /// <summary>
    /// <b>NOTE:</b> This is an internal undocumented feature for now. It is not clear whether this will be
    /// supported and stable in the long term.
    ///
    /// <para>The key that identifies the co-location group. Operators with the same co-location key will have
    /// their corresponding subtasks placed into the same slot by the scheduler.</para>
    ///
    /// <para>If this is null (which is the default), it means there is no co-location constraint.</para>
    /// </summary>
    public string? CoLocationGroupKey { get; private set; }

    /// <summary>The buffer timeout of this <see cref="Transformation"/> in milliseconds, see
    /// <see cref="SetBufferTimeout"/>.</summary>
    public long BufferTimeout { get; private set; } = -1;

    public Attribute Attribute { get; private set; } = new Attribute.Builder().Build();

    /// <summary>The transformations that are the immediate predecessors of the current transformation in the
    /// transformation graph.</summary>
    public abstract IReadOnlyList<Transformation> Inputs { get; }

    /// <summary>Changes the name of this <see cref="Transformation"/>.</summary>
    public void SetName(string name) => Name = name;

    /// <summary>Changes the description of this <see cref="Transformation"/>.</summary>
    public void SetDescription(string description)
    {
        ArgumentNullException.ThrowIfNull(description);
        Description = description;
    }

    /// <summary>Sets the parallelism of this <see cref="Transformation"/>.</summary>
    /// <param name="parallelism">The new parallelism to set on this <see cref="Transformation"/>.</param>
    /// <param name="parallelismConfigured">If true, the parallelism of the transformation is explicitly set
    /// and should be respected. Otherwise the parallelism can be changed at runtime.</param>
    public void SetParallelism(int parallelism, bool parallelismConfigured = true)
    {
        OperatorValidationUtils.ValidateParallelism(parallelism);
        Parallelism = parallelism;
        IsParallelismConfigured = parallelismConfigured && parallelism != ExecutionConfig.ParallelismDefault;
    }

    /// <summary>Sets the maximum parallelism for this stream transformation.</summary>
    /// <param name="maxParallelism">Maximum parallelism for this stream transformation.</param>
    public void SetMaxParallelism(int maxParallelism)
    {
        OperatorValidationUtils.ValidateMaxParallelism(maxParallelism, UpperBoundMaxParallelism);
        MaxParallelism = maxParallelism;
    }

    /// <summary>Sets the minimum and preferred resources for this stream transformation.</summary>
    /// <param name="minResources">The minimum resource of this transformation.</param>
    /// <param name="preferredResources">The preferred resource of this transformation.</param>
    public void SetResources(ResourceSpec minResources, ResourceSpec preferredResources)
    {
        OperatorValidationUtils.ValidateMinAndPreferredResources(minResources, preferredResources);
        MinResources = minResources;
        PreferredResources = preferredResources;
    }

    /// <summary>Declares that this transformation contains certain operator scope managed memory use
    /// case.</summary>
    /// <param name="managedMemoryUseCase">The use case that this transformation declares needing managed
    /// memory for.</param>
    /// <param name="weight">Use-case-specific weights for this transformation. Used for sharing managed
    /// memory across transformations for OPERATOR scope use cases. Check the individual
    /// <see cref="ManagedMemoryUseCase"/> for the specific weight definition.</param>
    /// <returns>The previous weight, if exist.</returns>
    public int? DeclareManagedMemoryUseCaseAtOperatorScope(
        ManagedMemoryUseCase managedMemoryUseCase, int weight)
    {
        if (managedMemoryUseCase.GetScope() != ManagedMemoryUseCases.Scope.Operator)
        {
            throw new ArgumentException("Use case is not operator scope.");
        }
        if (weight <= 0)
        {
            throw new ArgumentException("Weights for operator scope use cases must be greater than 0.");
        }

        int? previousWeight =
            _managedMemoryOperatorScopeUseCaseWeights.TryGetValue(managedMemoryUseCase, out int previous)
                ? previous
                : null;
        _managedMemoryOperatorScopeUseCaseWeights[managedMemoryUseCase] = weight;
        return previousWeight;
    }

    /// <summary>Declares that this transformation contains certain slot scope managed memory use
    /// case.</summary>
    /// <param name="managedMemoryUseCase">The use case that this transformation declares needing managed
    /// memory for.</param>
    public void DeclareManagedMemoryUseCaseAtSlotScope(ManagedMemoryUseCase managedMemoryUseCase)
    {
        if (managedMemoryUseCase.GetScope() != ManagedMemoryUseCases.Scope.Slot)
        {
            throw new ArgumentException("Use case is not slot scope.");
        }
        _managedMemorySlotScopeUseCases.Add(managedMemoryUseCase);
    }

    protected void UpdateManagedMemoryStateBackendUseCase(bool hasStateBackend)
    {
        if (hasStateBackend)
        {
            _managedMemorySlotScopeUseCases.Add(ManagedMemoryUseCase.StateBackend);
        }
        else
        {
            _managedMemorySlotScopeUseCases.Remove(ManagedMemoryUseCase.StateBackend);
        }
    }

    /// <summary>
    /// Sets an user provided hash for this operator. This will be used AS IS the create the JobVertexID.
    ///
    /// <para>The user provided hash is an alternative to the generated hashes, that is considered when
    /// identifying an operator through the default hash mechanics fails (e.g. because of changes between
    /// Flink versions).</para>
    ///
    /// <para><b>Important</b>: this should be used as a workaround or for trouble shooting. The provided hash
    /// needs to be unique per transformation and job. Otherwise, job submission will fail. Furthermore, you
    /// cannot assign user-specified hash to intermediate nodes in an operator chain and trying so will let
    /// your job fail.</para>
    ///
    /// <para>A use case for this is in migration between Flink versions or changing the jobs in a way that
    /// changes the automatically generated hashes. In this case, providing the previous hashes directly
    /// through this method (e.g. obtained from old logs) can help to reestablish a lost mapping from states
    /// to their target operator.</para>
    /// </summary>
    /// <param name="uidHash">The user provided hash for this operator. This will become the JobVertexID,
    /// which is shown in the logs and web ui.</param>
    public void SetUidHash(string uidHash)
    {
        ArgumentNullException.ThrowIfNull(uidHash);
        if (uidHash.Length != 32 || !uidHash.All(char.IsAsciiHexDigit))
        {
            throw new ArgumentException(
                "Node hash must be a 32 character String that describes a hex code. Found: " + uidHash);
        }
        UserProvidedNodeHash = uidHash;
    }

    /// <summary>
    /// Sets an ID for this <see cref="Transformation"/>. This is will later be hashed to a uidHash which is
    /// then used to create the JobVertexID (that is shown in logs and the web ui).
    ///
    /// <para>The specified ID is used to assign the same operator ID across job submissions (for example when
    /// starting a job from a savepoint).</para>
    ///
    /// <para><b>Important</b>: this ID needs to be unique per transformation and job. Otherwise, job
    /// submission will fail.</para>
    /// </summary>
    /// <param name="uid">The unique user-specified ID of this transformation.</param>
    public void SetUid(string? uid) => Uid = uid;

    /// <summary>
    /// Adds additional variables that will be added to scope of the metrics reported from this operator.
    ///
    /// <para>Some transformations might be translated into multiple operators and in such cases, metric
    /// variables might be assigned to just one specific operator. For example <c>SinkTransformation</c>'s
    /// additional variables are only inherited by the writer operator. They are not used for committer or
    /// global committer.</para>
    /// </summary>
    public virtual Transformation AddMetricVariable(string key, string value)
    {
        _additionalMetricVariables ??= [];
        _additionalMetricVariables[key] = value;
        return this;
    }

    /// <summary>
    /// Sets the slot sharing group of this transformation. Parallel instances of operations that are in the
    /// same slot sharing group will be co-located in the same TaskManager slot, if possible.
    ///
    /// <para>Initially, an operation is in the default slot sharing group. This can be explicitly set using
    /// <c>SetSlotSharingGroup("default")</c>.</para>
    /// </summary>
    /// <param name="slotSharingGroupName">The slot sharing group's name.</param>
    public void SetSlotSharingGroup(string slotSharingGroupName) =>
        SlotSharingGroup = SlotSharingGroup.NewBuilder(slotSharingGroupName).Build();

    /// <summary>
    /// Sets the slot sharing group of this transformation. Parallel instances of operations that are in the
    /// same slot sharing group will be co-located in the same TaskManager slot, if possible.
    ///
    /// <para>Initially, an operation is in the default slot sharing group. This can be explicitly set with
    /// constructing a <see cref="Common.Operators.SlotSharingGroup"/> with name <c>"default"</c>.</para>
    /// </summary>
    /// <param name="slotSharingGroup">which contains name and its resource spec.</param>
    public void SetSlotSharingGroup(SlotSharingGroup slotSharingGroup)
    {
        ArgumentNullException.ThrowIfNull(slotSharingGroup);
        SlotSharingGroup = slotSharingGroup;
    }

    /// <summary>
    /// <b>NOTE:</b> This is an internal undocumented feature for now. It is not clear whether this will be
    /// supported and stable in the long term.
    ///
    /// <para>Sets the key that identifies the co-location group. Operators with the same co-location key will
    /// have their corresponding subtasks placed into the same slot by the scheduler.</para>
    ///
    /// <para>Setting this to null means there is no co-location constraint.</para>
    /// </summary>
    public void SetCoLocationGroupKey(string? coLocationGroupKey) => CoLocationGroupKey = coLocationGroupKey;

    /// <summary>
    /// Returns the output type of this <see cref="Transformation"/> as a <see cref="TypeInformation"/>. Once
    /// this is used once the output type cannot be changed anymore using
    /// <see cref="Transformation{T}.SetOutputType"/>.
    /// </summary>
    /// <returns>The output type of this <see cref="Transformation"/></returns>
    /// <exception cref="InvalidTypesException">If the output type is missing (see
    /// <see cref="MissingTypeInfo{T}"/>).</exception>
    public abstract TypeInformation GetOutputType();

    /// <summary>
    /// Set the buffer timeout of this <see cref="Transformation"/>. The timeout defines how long data may
    /// linger in a partially full buffer before being sent over the network.
    ///
    /// <para>Lower timeouts lead to lower tail latencies, but may affect throughput. For Flink 1.5+, timeouts
    /// of 1ms are feasible for jobs with high parallelism.</para>
    ///
    /// <para>A value of -1 means that the default buffer timeout should be used. A value of zero indicates
    /// that no buffering should happen, and all records/events should be immediately sent through the
    /// network, without additional buffering.</para>
    /// </summary>
    /// <param name="bufferTimeout">The buffer timeout in milliseconds.</param>
    public void SetBufferTimeout(long bufferTimeout)
    {
        if (bufferTimeout < -1)
        {
            throw new ArgumentException(
                "The buffer timeout must be at least 0, or -1 (use the default buffer timeout).");
        }
        BufferTimeout = bufferTimeout;
    }

    /// <summary>
    /// Returns all transitive predecessor <see cref="Transformation"/>s of this <see cref="Transformation"/>.
    /// This is, for example, used when determining whether a feedback edge of an iteration actually has the
    /// iteration head as a predecessor.
    /// </summary>
    /// <returns>The list of transitive predecessors.</returns>
    protected abstract IReadOnlyList<Transformation> GetTransitivePredecessorsInternal();

    /// <summary>
    /// Returns all transitive predecessor <see cref="Transformation"/>s of this <see cref="Transformation"/>.
    /// This is, for example, used when determining whether a feedback edge of an iteration actually has the
    /// iteration head as a predecessor. This method is just a wrapper on top of
    /// <see cref="GetTransitivePredecessorsInternal"/> method with public access. It uses caching internally.
    /// </summary>
    /// <returns>The list of transitive predecessors.</returns>
    public IReadOnlyList<Transformation> GetTransitivePredecessors() =>
        _transitivePredecessors ??= GetTransitivePredecessorsInternal();

    /// <summary>Enabling the async state for this transformation.</summary>
    public virtual void EnableAsyncState() =>
        // Subclass should override this method if they support async state processing.
        throw new NotSupportedException(
            "The transformation does not support async state, or you are enabling the async state without a "
                + "keyed context (not behind a KeyBy()).");

    public void SetAttribute(Attribute attribute) => Attribute = attribute;
}

/// <summary>
/// A <see cref="Transformation{T}"/> represents the operation that creates a DataStream. Every DataStream has
/// an underlying <see cref="Transformation{T}"/> that is the origin of said DataStream.
///
/// <para>API operations such as DataStream#map create a tree of <see cref="Transformation{T}"/>s underneath.
/// When the stream program is to be executed this graph is translated to a StreamGraph using
/// StreamGraphGenerator.</para>
///
/// <para>A <see cref="Transformation{T}"/> does not necessarily correspond to a physical operation at
/// runtime. Some operations are only logical concepts. Examples of this are union, split/select data stream,
/// partitioning.</para>
///
/// <para>The following graph of <see cref="Transformation{T}"/>s:</para>
///
/// <code><![CDATA[
///   Source              Source
///      +                   +
///      |                   |
///      v                   v
///  Rebalance          HashPartition
///      +                   +
///      |                   |
///      |                   |
///      +------>Union<------+
///                +
///                |
///                v
///              Split
///                +
///                |
///                v
///              Select
///                +
///                v
///               Map
///                +
///                |
///                v
///              Sink
/// ]]></code>
///
/// <para>Would result in this graph of operations at runtime:</para>
///
/// <code><![CDATA[
/// Source              Source
///   +                   +
///   |                   |
///   |                   |
///   +------->Map<-------+
///             +
///             |
///             v
///            Sink
/// ]]></code>
///
/// <para>The information about partitioning, union, split/select end up being encoded in the edges that
/// connect the sources to the map operation.</para>
///
/// <para>PORT NOTES:</para>
/// <list type="bullet">
///   <item><description>Java compares transformations by their ID and their settings. The ID is unique, so a
///   transformation is only equal to itself, which is also .NET's default. But Java's hash code changes with
///   the settings, so a transformation in a map is lost after a call of <c>setName</c>, for example. The
///   port's does not change.</description></item>
///   <item><description>For the same reason, Java computes the transitive predecessors again after such a
///   call. The port computes them once.</description></item>
/// </list>
/// </summary>
/// <typeparam name="T">The type of the elements that result from this
/// <see cref="Transformation{T}"/></typeparam>
[Internal]
public abstract class Transformation<T> : Transformation
{
    private TypeInformation<T> _outputType;

    // This is used to handle MissingTypeInfo. As long as the outputType has not been queried it can still be
    // changed using SetOutputType(). Afterwards an exception is thrown when trying to change the output type.
    private bool _typeUsed;

    /// <summary>Creates a new <see cref="Transformation{T}"/> with the given name, output type and
    /// parallelism.</summary>
    /// <param name="name">The name of the <see cref="Transformation{T}"/>, this will be shown in
    /// Visualizations and the Log</param>
    /// <param name="outputType">The output type of this <see cref="Transformation{T}"/></param>
    /// <param name="parallelism">The parallelism of this <see cref="Transformation{T}"/></param>
    /// <param name="parallelismConfigured">If true, the parallelism of the transformation is explicitly set
    /// and should be respected. Otherwise the parallelism can be changed at runtime.</param>
    protected Transformation(
        string name, TypeInformation<T> outputType, int parallelism, bool parallelismConfigured = true)
        : base(name, parallelism, parallelismConfigured)
    {
        _outputType = outputType;
    }

    /// <summary>
    /// Tries to fill in the type information. Type information can be filled in later when the program uses a
    /// type hint. This method checks whether the type information has ever been accessed before and does not
    /// allow modifications if the type was accessed already. This ensures consistency by making sure
    /// different parts of the operation do not assume different type information.
    /// </summary>
    /// <param name="outputType">The type information to fill in.</param>
    /// <exception cref="InvalidOperationException">Thrown, if the type information has been accessed
    /// before.</exception>
    public void SetOutputType(TypeInformation<T> outputType)
    {
        if (_typeUsed)
        {
            throw new InvalidOperationException(
                "TypeInformation cannot be filled in for the type after it has been used. "
                    + "Please make sure that the type info hints are the first call after"
                    + " the transformation function, "
                    + "before any access to types or semantic properties, etc.");
        }
        _outputType = outputType;
    }

    /// <inheritdoc/>
    public override TypeInformation<T> GetOutputType()
    {
        if (_outputType is MissingTypeInfo<T> typeInfo)
        {
            throw new InvalidTypesException(
                "The return type of function '"
                    + typeInfo.FunctionName
                    + "' could not be determined automatically. "
                    + "You can give type information hints by using the Returns(...) "
                    + "method on the result of the transformation call, or by letting "
                    + "your function implement the 'IResultTypeQueryable' "
                    + "interface.",
                typeInfo.TypeException);
        }
        _typeUsed = true;
        return _outputType;
    }

    /// <inheritdoc/>
    public override Transformation<T> AddMetricVariable(string key, string value)
    {
        base.AddMetricVariable(key, value);
        return this;
    }

    public override string ToString() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"{GetType().Name.Split('`')[0]}{{id={Id}, name='{Name}', outputType={_outputType}, "
                + $"parallelism={Parallelism}}}");
}
