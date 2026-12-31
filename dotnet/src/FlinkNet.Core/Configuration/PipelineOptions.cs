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

using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Cache;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// The configuration options for job execution.
///
/// <para>PORT NOTES:</para>
/// <list type="bullet">
///   <item><description>Only the options of <see cref="ExecutionConfig"/>, of
///   <see cref="DistributedCache"/> and of the alignment of watermarks are ported so far; the others
///   follow with the code that reads them.</description></item>
///   <item><description>The port has neither Kryo nor Avro serializers. Their options are kept so
///   that existing configuration files stay valid, but they have no effect.</description></item>
/// </list>
/// </summary>
[PublicEvolving]
public static class PipelineOptions
{
    public static readonly ConfigOption<bool> AutoGenerateUids =
        ConfigOptions.Key("pipeline.auto-generate-uids")
            .BooleanType()
            .DefaultValue(true)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "When auto-generated UIDs are disabled, users are forced to manually specify UIDs on DataStream applications.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "It is highly recommended that users specify UIDs before deploying to"
                            + " production since they are used to match state in savepoints to operators"
                            + " in a job. Because auto-generated ID's are likely to change when modifying"
                            + " a job, specifying custom IDs allow an application to evolve over time"
                            + " without discarding state.")
                    .Build());

    public static readonly ConfigOption<TimeSpan> AutoWatermarkInterval =
        ConfigOptions.Key("pipeline.auto-watermark-interval")
            .DurationType()
            .DefaultValue(TimeSpan.FromMilliseconds(200))
            .WithDescription(
                "The interval of the automatic watermark emission. Watermarks are used throughout"
                    + " the streaming system to keep track of the progress of time. They are used, for example,"
                    + " for time based windowing.");

    public static readonly ConfigOption<ExecutionConfig.ClosureCleanerLevel> ClosureCleanerLevel =
        ConfigOptions.Key("pipeline.closure-cleaner-level")
            .EnumType<ExecutionConfig.ClosureCleanerLevel>()
            .DefaultValue(ExecutionConfig.ClosureCleanerLevel.Recursive)
            .WithDescription("Configures the mode in which the closure cleaner works.");

    public static readonly ConfigOption<bool> ForceAvro =
        ConfigOptions.Key("pipeline.force-avro")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Forces Flink to use the Apache Avro serializer for POJOs.")
                    .LineBreak()
                    .LineBreak()
                    .Text("Important: Make sure to include the %s module.", Code("flink-avro"))
                    .Build());

    public static readonly ConfigOption<bool> ForceKryo =
        ConfigOptions.Key("pipeline.force-kryo")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "If enabled, forces TypeExtractor to use Kryo serializer for POJOS even though we could"
                    + " analyze as POJO. In some cases this might be preferable. For example, when using interfaces"
                    + " with subclasses that cannot be analyzed as POJO.");

    public static readonly ConfigOption<bool> ForceKryoAvro =
        ConfigOptions.Key("pipeline.force-kryo-avro")
            .BooleanType()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text("Forces Flink to register avro classes in kryo serializer.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Important: Make sure to include the flink-avro module."
                            + " Otherwise, nothing will be registered. For backward compatibility,"
                            + " the default value is empty to conform to the behavior of the older version."
                            + " That is, always register avro with kryo, and if flink-avro is not in the class"
                            + " path, register a dummy serializer. In Flink-2.0, we will set the default value to true.")
                    .Build());

    // PORT NOTE: the description names .NET's NotSupportedException
    public static readonly ConfigOption<bool> GenericTypes =
        ConfigOptions.Key("pipeline.generic-types")
            .BooleanType()
            .DefaultValue(true)
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "If the use of generic types is disabled, Flink will throw an %s whenever it encounters"
                            + " a data type that would go through Kryo for serialization.",
                        Code("NotSupportedException"))
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "Disabling generic types can be helpful to eagerly find and eliminate the use of types"
                            + " that would go through Kryo serialization during runtime. Rather than checking types"
                            + " individually, using this option will throw exceptions eagerly in the places where generic"
                            + " types are used.")
                    .LineBreak()
                    .LineBreak()
                    .Text(
                        "We recommend to use this option only during development and pre-production"
                            + " phases, not during actual production use. The application program and/or the input data may be"
                            + " such that new, previously unseen, types occur at some point. In that case, setting this option"
                            + " would cause the program to fail.")
                    .Build());

    public static readonly ConfigOption<IDictionary<string, string>> GlobalJobParameters =
        ConfigOptions.Key("pipeline.global-job-parameters")
            .MapType()
            .NoDefaultValue()
            .WithDescription(
                "Register a custom, serializable user configuration object. The configuration can be "
                    + " accessed in operators");

    public static readonly ConfigOption<int> MaxParallelism =
        ConfigOptions.Key("pipeline.max-parallelism")
            .IntType()
            .DefaultValue(-1)
            .WithDescription(
                "The program-wide maximum parallelism used for operators which haven't specified a"
                    + " maximum parallelism. The maximum parallelism specifies the upper limit for dynamic scaling and"
                    + " the number of key groups used for partitioned state."
                    + " Changing the value explicitly when recovery from original job will lead to state incompatibility."
                    + " Must be less than or equal to 32768.");

    public static readonly ConfigOption<bool> ObjectReuse =
        ConfigOptions.Key("pipeline.object-reuse")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "When enabled objects that Flink internally uses for deserialization and passing"
                    + " data to user-code functions will be reused. Keep in mind that this can lead to bugs when the"
                    + " user-code function of an operation is not aware of this behaviour.");

    // PORT NOTE: the description leaves out the serializer type "kryo", which the port rejects, and
    // shows .NET type names, which include the assembly (Java's class loader finds a class without
    // being told its jar)
    public static readonly ConfigOption<IList<string>> SerializationConfig =
        ConfigOptions.Key("pipeline.serialization-config")
            .StringType()
            .AsList()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "List of pairs of class names and serializer configs to be used."
                            + " There is a %s field in the serializer config and each type has its own configuration."
                            + " Note: only standard YAML config parser is supported, please use \"config.yaml\" as the config file."
                            + " Class names include the name of their assembly, as in %s."
                            + " The fields involved are:",
                        Code("type"),
                        Code("Example.Event, Example"))
                    .List(
                        Text(
                            "%s: the serializer type which could be \"pojo\" or \"typeinfo\"."
                                + " If the serializer type is \"pojo\","
                                + " it means the data type will use POJO serializer directly.",
                            Code("type")),
                        Text(
                            "%s: the class name for type \"typeinfo\"."
                                + " It should be a subclass of %s.",
                            Code("class"),
                            Code("FlinkNet.Api.Common.TypeInfo.TypeInfoFactory")))
                    .Text("Example:")
                    .LineBreak()
                    .Add(
                        Code(
                            "['Example.Event, Example': {type: pojo},"
                                + " 'Example.Order, Example': {type: typeinfo, class: 'Example.OrderTypeInfoFactory, Example'}]"))
                    .Build());

    public static readonly ConfigOption<IList<string>> CachedFiles =
        ConfigOptions.Key("pipeline.cached-files")
            .StringType()
            .AsList()
            .NoDefaultValue()
            .WithDescription(
                DescriptionDoc.Builder()
                    .Text(
                        "Files to be registered at the distributed cache under the given name. The files "
                            + "will be accessible from any user-defined function in the (distributed) "
                            + "runtime under a local path. Files may be local files (which will be "
                            + "distributed via BlobServer), or files in a distributed file system. The "
                            + "runtime will copy the files temporarily to a local cache, if needed.")
                    .LineBreak()
                    .LineBreak()
                    .Text("Example:")
                    .LineBreak()
                    .Add(
                        Code("name:file1,path:'file:///tmp/file1';name:file2,path:'hdfs:///tmp/file2'"))
                    .Build());

    // PORT NOTE: the description names .NET's NotSupportedException
    public static readonly ConfigOption<bool> AllowUnalignedSourceSplits =
        ConfigOptions.Key("pipeline.watermark-alignment.allow-unaligned-source-splits")
            .BooleanType()
            .DefaultValue(false)
            .WithDescription(
                "If watermark alignment is used, sources with multiple splits will "
                    + "attempt to pause/resume split readers to avoid watermark "
                    + "drift of source splits. "
                    + "However, if split readers don't support pause/resume, an "
                    + "NotSupportedException will be thrown when there is "
                    + "an attempt to pause/resume. To allow use of split readers that "
                    + "don't support pause/resume and, hence, to allow unaligned splits "
                    + "while still using watermark alignment, set this parameter to true. "
                    + "The default value is false. Note: This parameter may be "
                    + "removed in future releases.");

    [Experimental]
    public static readonly ConfigOption<int> WatermarkAlignmentBufferSize =
        ConfigOptions.Key("pipeline.watermark-alignment.buffer-size")
            .IntType()
            .DefaultValue(3)
            .WithDescription(
                "Controls size of the ring buffer used to smooth out watermark alignment "
                    + "due to the inherent latency of the alignment process. Allowed watermarks "
                    + "are announced at the updateInterval and this means they are often out of "
                    + "date after the round trip, which means that watermark alignment might be "
                    + "pausing splits too much using this outdated information. To address this "
                    + "problem, when pausing consumption of records, max allowed watermark is "
                    + "not checked against the latest value of the watermark in any given "
                    + "split/source, but against the oldest value in the ring buffer, that is "
                    + "updated at every updateInterval. This is the config option that controls "
                    + "the size of the ring buffer. The default buffer size is 3. Buffer size of "
                    + "1 can result in under utilised job's resources when processing backlog of "
                    + "records. Size of the buffer de facto delays the application of the "
                    + "watermark alignment process by that many updateIntervals. With the "
                    + "default size 3, splits can produce arbitrary amount of records for the "
                    + "duration of 3 * updateInterval before watermark alignment might pause "
                    + "them. You can set the watermarkBufferSize to 0 to restore pre Flink 2.3 "
                    + "behaviour with sampling disabled and always using the latest watermark. "
                    + "The default value of 3 has been chosen to cover the round trip delay of "
                    + "watermark alignment that is equal to 2 updateIntervals plus one more to "
                    + "cover for network/GC or other hiccups. ");
}
