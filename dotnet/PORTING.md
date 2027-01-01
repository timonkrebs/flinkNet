<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# FlinkNet — Porting Apache Flink from Java to .NET

This directory contains **FlinkNet**, an incremental port of Apache Flink to .NET (C#).
The original Java sources stay in the repository root and serve as the porting
reference; modules are ported bottom-up along the Maven dependency graph and the
Java tree is removed only once the port is complete.

## Status

| Flink module (Java)    | .NET project                              | Status      |
|------------------------|-------------------------------------------|-------------|
| `flink-annotations`    | `src/FlinkNet.Annotations`                | ✅ ported   |
| `flink-core-api`       | `src/FlinkNet.Core.Api`                   | ✅ ported   |
| `flink-core`           | `src/FlinkNet.Core`                       | 🟨 in progress |
| `flink-metrics-core`   | `src/FlinkNet.Metrics.Core`               | 🟨 in progress |
| `flink-datastream-api` | `src/FlinkNet.DataStream.Api`             | ✅ ported   |
| `flink-rpc`            | `src/FlinkNet.Rpc`                        | 🟨 in progress |
| `flink-runtime`        | `src/FlinkNet.Runtime`                    | 🟨 in progress |
| `flink-streaming-java` | `src/FlinkNet.Streaming` (planned)        | ⬜          |
| `flink-clients`        | `src/FlinkNet.Clients` (planned)          | ⬜          |
| `flink-table/*`        | `src/FlinkNet.Table.*` (planned)          | ⬜          |

Build and test everything with:

```bash
cd dotnet
dotnet build
dotnet test
```

## Project layout

- One .NET project per Flink Maven module, named `FlinkNet.<Module>`
  (e.g. `flink-core-api` → `FlinkNet.Core.Api`).
- Tests go to `test/FlinkNet.<Module>.Tests` using xUnit, one test class per
  ported Java test class.
- Directory structure inside a project mirrors the namespace below the
  `FlinkNet` root (`RootNamespace` is `FlinkNet`).

## Naming and namespace mapping

| Java package                              | C# namespace                      |
|-------------------------------------------|-----------------------------------|
| `org.apache.flink`                        | `FlinkNet`                        |
| `org.apache.flink.annotation`             | `FlinkNet.Annotations`            |
| `org.apache.flink.annotation.docs`        | `FlinkNet.Annotations.Docs`       |
| `org.apache.flink.api.common`             | `FlinkNet.Api.Common`             |
| `org.apache.flink.api.common.accumulators` | `FlinkNet.Api.Common.Accumulators` |
| `org.apache.flink.api.common.attribute`   | `FlinkNet.Api.Common.Attributes`  |
| `org.apache.flink.api.common.cache`       | `FlinkNet.Api.Common.Cache`       |
| `org.apache.flink.api.common.eventtime`   | `FlinkNet.Api.Common.EventTime`   |
| `org.apache.flink.api.common.externalresource` | `FlinkNet.Api.Common.ExternalResource` |
| `org.apache.flink.api.common.functions`   | `FlinkNet.Api.Common.Functions`   |
| `org.apache.flink.api.common.functions.util` | `FlinkNet.Api.Common.Functions.Util` |
| `org.apache.flink.api.common.operators`   | `FlinkNet.Api.Common.Operators`   |
| `org.apache.flink.api.common.operators.util` | `FlinkNet.Api.Common.Operators.Util` |
| `org.apache.flink.api.common.resources`   | `FlinkNet.Api.Common.Resources`   |
| `org.apache.flink.api.common.state`       | `FlinkNet.Api.Common.State`       |
| `org.apache.flink.api.common.state.v2`    | `FlinkNet.Api.Common.State.V2`    |
| `org.apache.flink.api.common.time`        | `FlinkNet.Api.Common.Time`        |
| `org.apache.flink.api.common.typeinfo`    | `FlinkNet.Api.Common.TypeInfo`    |
| `org.apache.flink.api.common.typeutils`   | `FlinkNet.Api.Common.TypeUtils`   |
| `org.apache.flink.api.common.serialization` | `FlinkNet.Api.Common.Serialization` |
| `org.apache.flink.api.common.watermark`   | `FlinkNet.Api.Common.Watermarks`  |
| `org.apache.flink.api.connector.dsv2`     | `FlinkNet.Api.Connector.DsV2`     |
| `org.apache.flink.api.connector.sink2`    | `FlinkNet.Api.Connector.Sink2`    |
| `org.apache.flink.api.connector.source`   | `FlinkNet.Api.Connector.Source`   |
| `org.apache.flink.api.connector.source.lib[.util]` | `FlinkNet.Api.Connector.Source.Lib[.Util]` |
| `org.apache.flink.api.connector.source.util.ratelimit` | `FlinkNet.Api.Connector.Source.Util.RateLimit` |
| `org.apache.flink.api.dag`                | `FlinkNet.Api.Dag`                |
| `org.apache.flink.api.java.functions`     | `FlinkNet.Api.Functions`          |
| `org.apache.flink.api.java.tuple`         | `FlinkNet.Api.Tuples`             |
| `org.apache.flink.api.java.typeutils`     | `FlinkNet.Api.TypeUtils`          |
| `org.apache.flink.api.java.typeutils.runtime` | `FlinkNet.Api.TypeUtils.Runtime` |
| `org.apache.flink.configuration`          | `FlinkNet.Configuration`          |
| `org.apache.flink.datastream.api[.*]`     | `FlinkNet.DataStream.Api[.*]`     |
| `org.apache.flink.core.execution`         | `FlinkNet.Core.Execution`         |
| `org.apache.flink.core.fs`                | `FlinkNet.Core.Fs`                |
| `org.apache.flink.core.fs.local`          | `FlinkNet.Core.Fs.Local`          |
| `org.apache.flink.core.io`                | `FlinkNet.Core.Io`                |
| `org.apache.flink.metrics`                | `FlinkNet.Metrics`                |
| `org.apache.flink.metrics.groups`         | `FlinkNet.Metrics.Groups`         |
| `org.apache.flink.core.memory`            | `FlinkNet.Core.Memory`            |
| `org.apache.flink.runtime.<package>`      | `FlinkNet.Runtime.<Package>`, except: |
| `org.apache.flink.runtime.executiongraph` | `FlinkNet.Runtime.ExecutionGraphs` |
| `org.apache.flink.runtime.io.network.buffer` | `FlinkNet.Runtime.Io.Network.Buffers` |
| `org.apache.flink.runtime.jobgraph`       | `FlinkNet.Runtime.JobGraphs`      |
| `org.apache.flink.runtime.rpc`            | `FlinkNet.Runtime.Rpc`            |
| `org.apache.flink.runtime.rpc.exceptions` | `FlinkNet.Runtime.Rpc.Exceptions` |
| `org.apache.flink.runtime.rpc.pekko`      | `FlinkNet.Runtime.Rpc.Local`      |
| `org.apache.flink.streaming.<package>`    | `FlinkNet.Streaming.<Package>`, except: |
| `org.apache.flink.streaming.api.watermark` | `FlinkNet.Streaming.Api.Watermarks` |
| `org.apache.flink.streaming.runtime.streamrecord` | `FlinkNet.Streaming.Runtime.StreamRecords` |
| `org.apache.flink.streaming.runtime.watermarkstatus` | `FlinkNet.Streaming.Runtime.WatermarkStatuses` |
| `org.apache.flink.types`                  | `FlinkNet.Types`                  |
| `org.apache.flink.util`                   | `FlinkNet.Util`                   |
| `org.apache.flink.util.clock`             | `FlinkNet.Util.Clocks`            |
| `org.apache.flink.util.concurrent`        | `FlinkNet.Util.Concurrent`        |

The `java` segment of Java package names is dropped — it is meaningless in .NET.

## Language conventions

The port keeps Flink's architecture and API shape recognizable so that porting
higher layers stays mechanical, but uses .NET idioms wherever a Java construct
has a native C# equivalent:

1. **Interfaces** get the `I` prefix: `ValueState<T>` → `IValueState<T>`,
   `Function` → `IFunction`. Java default methods become C# default interface
   methods. The static methods and constants of a generic interface go to a
   static class without the prefix (`WatermarkStrategy.ForGenerator`), since in
   .NET they would need the type arguments of the interface.
2. **Annotations** become attributes: `@Public` → `[Public]`
   (class `PublicAttribute`). Java `@Target` maps to `[AttributeUsage]`;
   `@Retention(RUNTIME)` needs no equivalent (CLR attributes are always
   retained).
3. **Methods/fields** become PascalCase. Simple Java getters/setters become C#
   properties (`getBytes()` → `Bytes`); getters that compute or take arguments
   stay methods. If a class has setters that return the object for chaining
   (`ExecutionConfig`) or that take several arguments (`Transformation`), all
   of its setters stay `SetX` methods and the getters become read-only
   properties. A getter also stays a method if it changes the object
   (`Transformation.GetOutputType()`), or if a nested type has its name
   (`StateTtlConfig.GetUpdateType()`), since C# does not allow a property with
   the same name.
4. **Javadoc** becomes XML doc comments: `{@link X}` → `<see cref="X"/>`,
   `<p>` → `<para>`, `{@code x}` → `<c>x</c>`, `<pre>{@code ...}</pre>` →
   `<code>...</code>`.
5. **Checked exceptions** are dropped (`throws Exception` has no C#
   equivalent). Exception type mapping:
   - `IllegalArgumentException` → `ArgumentException`
   - `IllegalStateException` → `InvalidOperationException`
   - `NullPointerException` / `Objects.requireNonNull` → `ArgumentNullException`
   - `UnsupportedOperationException` → `NotSupportedException`
   - `NumberFormatException` → `FormatException`
   - `IndexOutOfBoundsException` → `IndexOutOfRangeException`
   - `ClosedChannelException` and "Stream Closed" → `ObjectDisposedException`

   There are no suppressed exceptions in .NET. If closing several objects
   fails more than once, all exceptions are in an `AggregateException`; a
   single one is thrown as it is (`IOUtils.CloseAll`).
6. **`java.io.Serializable`** is dropped. Java serializes a function in order to
   give each parallel instance of an operator its own copy. .NET can't
   serialize lambdas, so the port copies functions in memory, field by field
   (`InstantiationUtil.Clone`). A `transient` field becomes a field with
   `[NonSerialized]`, which the copy leaves out. Data is serialized by Flink's
   own `TypeSerializer` stack; CLR binary serialization is obsolete and is not
   used.
7. **Java functional interfaces** map to delegates: `Function<T,R>` →
   `Func<T,R>`, `Supplier<T>` → `Func<T>`, `Consumer<T>` → `Action<T>`,
   `BiFunction<T,U,R>` → `Func<T,U,R>`. The whole
   `org.apache.flink.util.function` package (`ThrowingConsumer`,
   `FunctionWithException`, `TriFunction`, …) is **not ported**: those types
   exist only because Java lambdas cannot throw checked exceptions or are not
   serializable; in C# plain `Func<>`/`Action<>` cover all of them.
   Flink interfaces that are themselves `@FunctionalInterface` (e.g.
   `ReduceFunction`) stay interfaces to preserve the API shape. A C# lambda
   expression cannot implement an interface, so methods that take such an
   interface get an overload with a `Func` (`ReducingStateDescriptor`).
8. **`Optional<T>`** becomes a nullable (`T?`); `Optional<Boolean>` and Flink's
   `TernaryBoolean` → `bool?`.
9. **Closing, futures and iterators**: `AutoCloseable` becomes `IDisposable`,
   so that `using` works; `AutoCloseableAsync` becomes `IAutoCloseableAsync`,
   which works with `await using`; `CompletableFuture<T>` becomes `Task<T>`; an
   `Executor` for background work becomes a `TaskScheduler`, while a
   `ScheduledExecutor` becomes an `IScheduledExecutor`; and `Iterator<T>`
   becomes `IEnumerator<T>`, whose `Current` is the element that Java's
   `next()` has returned last. `CloseableIterator<T>` becomes
   `IEnumerator<T>` as well, since every enumerator can be disposed; its
   static methods are in `CloseableIterators`.
10. **Boxed primitives in generics** (`Tuple2<Integer, String>`) become the C#
    primitives (`Tuple2<int, string>`); generics over value types need no boxing
    in .NET. Where the Java code relies on null boxed values, use the nullable
    form (`int?`). A non-nullable value type cannot hold null, so the port
    rejects a null read from a stream or assigned to a field with a clear error
    instead of fabricating `default(T)`. Java's signed `byte`/`Byte` maps to
    `sbyte`, not the unsigned CLR `byte`, so values, ordering and arithmetic
    match Flink; raw binary data (buffers, `byte[]` payloads) stays `byte`.
11. **Big numbers, dates and times** become the closest .NET types:
    `BigDecimal` → `decimal` (up to 28 digits), `LocalDate` → `DateOnly`,
    `LocalTime` → `TimeOnly`, `LocalDateTime` → `DateTime`, `Instant` →
    `DateTimeOffset`, `Duration` → `TimeSpan` (all with a precision of 100 ns),
    `UUID` → `Guid`. Classes named after a Java type keep that name
    (`LocalDateSerializer`).
12. **`equals`/`hashCode`/`toString`** become `Equals`/`GetHashCode`/`ToString`
    overrides with the same semantics. Where Flink depends on the exact hash
    or order of a JDK type (key partitioning, sorting), use
    `Util.JavaPrimitives` rather than the .NET built-ins: .NET string hashes
    are randomized per process, `string.CompareTo` is culture-sensitive,
    several primitive hashes differ, and `double.CompareTo` orders NaN and
    -0.0 differently from `Double.compare`. Keys, which can have any type, are
    hashed and compared with `ContentEqualityComparer<T>`.
13. **Locale-sensitive formatting** (`String.format(Locale.ROOT, …)`) uses
    `CultureInfo.InvariantCulture`.
14. **Generated code stays generated**: the tuple classes are produced by
    `tools/generate_tuples.py` (port of Flink's `TupleGenerator`); edit the
    generator, not the output.
15. Every file keeps the Apache License 2.0 header.
16. **Enums**: a C# enum has no methods. The methods of a Java enum become
    extension methods in a static class with the plural of its name
    (`RowKind` → `RowKinds`), which also has its constants and its static
    methods. The descriptions of a `DescribedEnum` become `[EnumDescription]`
    attributes.
17. **Logging** uses `Microsoft.Extensions.Logging` in place of SLF4J. The
    logger of a class is `private static readonly ILogger Log =
    FlinkLogging.CreateLogger(typeof(X))`. `LOG.info` becomes
    `Log.LogInformation`, `LOG.warn` becomes `Log.LogWarning`, and so on, and
    each `{}` in a message gets a name, such as `{File}`. A program sees the
    messages once it has set `FlinkLogging.LoggerFactory`.
18. **Interruptions**: the thread of a task is interrupted when the task is
    cancelled. In Java, this neither affects `synchronized` nor the completion
    of a future. In .NET, `Thread.Interrupt` also breaks `lock` and the locks
    inside of .NET's own classes. Therefore:
    - Locks are taken with `using (Synchronized.On(_lock))`.
    - Futures are completed with `FutureUtils.Complete`.
    - Log messages are written with the methods of `FlinkLoggerExtensions`. The
      compiler finds them before those of the logging library.
    - Threads are interrupted with `Interruption.Interrupt`, so that they can
      put this off. `Interruption.Restore` takes the place of
      `Thread.currentThread().interrupt()`.
    - Code that can't be interrupted in Java, and would do damage if it ended
      halfway, such as the clean-up of a checkpoint, runs within
      `using (Interruption.Delay())`.

    `CompiledCodeTest` checks the locks and the log messages, and also that each
    message has the right number of arguments.

## Porting order (dependency-driven roadmap)

1. ✅ `flink-annotations`, `flink-core-api` — pure API surface, no logic.
2. 🟨 `flink-core` — configuration, filesystems, memory segments, type
   serialization core. Biggest foundational chunk (~1.3k files); ported in
   slices: `configuration` → `util` → `core.memory` → `core.fs` →
   `api.common.typeutils` → `core.io`.
   - ✅ configuration mechanism: `ConfigOption`/`ConfigOptions`,
     `Configuration` (+`UnmodifiableConfiguration`, `DelegatingConfiguration`),
     `ConfigurationUtils` conversions, `ConfigUtils` encode/decode,
     `StructuredOptionsSplitter`, `description/*`, minimal
     `GlobalConfiguration`/`SecurityOptions` (sensitivity only), and
     `util.TimeUtils` (`Duration` → `TimeSpan`).
   - Additional conventions established here: Java's
     `Optional<T> getOptional(...)` maps to the .NET try-pattern
     (`bool TryGet(..., out T)`); value-type option defaults are stored
     boxed (`null` = no default, see `ConfigOption.DefaultValueBoxed`);
     structured values render as standard YAML flow strings (the legacy
     Flink 1.x format remains supported as a parsing fallback); an enum
     member whose Java name differs by more than its case (`TOP_LEVEL` →
     `TopLevel`) declares it with `[EnumMember(Value = "TOP_LEVEL")]`,
     and configurations read and write that name.
   - ✅ YAML layer: `YamlParserUtils` (YamlDotNet for parsing, with the
     line breaks and the core schema of YAML 1.2 on top; hand-rolled
     flow/block emitters that match SnakeYAML's output),
     `GlobalConfiguration.LoadConfiguration`
     (config.yaml + flatten + dynamic properties),
     `Configuration.ToFileWritableMap`, and YAML-first
     `ConfigurationUtils` conversions with the legacy format as parsing
     fallback — matching Flink 2.x behavior.
   - ✅ util foundation: `MathUtils`, `StringUtils` (hex/random/array
     helpers; DataView string I/O deferred to `core.memory`),
     `AbstractID`, `FlinkException`/`FlinkRuntimeException`,
     `ICollector<T>`. Not ported by design: `Preconditions` (use
     `ArgumentNullException.ThrowIfNull` & friends), `CollectionUtil`
     capacity helpers (Dictionary/List capacity constructors), and
     `WrappingRuntimeException` (checked-exception tunneling is
     unnecessary in C#).
   - ✅ core.memory foundation: `IDataInputView`/`IDataOutputView`
     (full Java DataInput/DataOutput contract, big-endian wire format),
     `MemorySegment` (heap byte[] or native memory via unsafe code, with
     native-order accessors plus explicit BE/LE variants and `AsSpan` in
     place of ByteBuffer views), `MemorySegmentFactory`,
     `DataOutputSerializer`/`DataInputDeserializer` (incl. Java modified
     UTF-8), and the Stream view wrappers. Deferred: paged views
     (`AbstractPagedInput/OutputView`, RandomAccess views), segment
     `get/put(DataInput/Output)` overloads, `ByteArray*StreamWithPos`.
   - ✅ typeutils foundation: `TypeSerializer<T>` abstract base,
     `TypeSerializerSingleton<T>`, the nine primitive serializers
     (bool/byte/short/char/int/long/float/double/string) and
     `StringValue` varint string I/O. The `TypeSerializerSnapshot`
     schema-evolution subsystem, `GenericArraySerializer` and the first
     Value types followed in their own slices (below).
   - ✅ composite serializers: `ListSerializer<T>`
     (`IList<T>`, size + elements), `MapSerializer<TKey,TValue>`
     (`IDictionary<K,V>`, size + entries with per-value null flags),
     `SetSerializer<T>` (`ISet<T>`, size + elements with null flags)
     and `NullableSerializer<T>` (null flag + value),
     wire-compatible with Java. Nulls that a non-nullable value type
     cannot hold (Java `Integer` values/elements read as `int`) are
     rejected on read; use the nullable form (`int?`) for such data.
     Null map keys (allowed by Java's `HashMap`) are rejected on read,
     since .NET dictionaries cannot hold them.
   - ✅ type information: `TypeInformation<T>` abstract base (with a
     non-generic base for Java's `TypeInformation<?>`), `BasicTypeInfo`
     for the nine basic types incl. Java's auto-cast tables and
     `IAtomicType<T>.CreateComparator`, and
     `TupleSerializer<T>` (merged TupleSerializerBase/TupleSerializer).
     Java reads and writes the fields as objects. The port accesses the
     members `F0`, `F1`, ... with compiled functions
     (`TupleFieldAccessor`), so fields are not boxed.
     `CompositeType<T>` creates the comparator
     for any fields, also nested ones, and `TupleTypeInfo<T>` resolves
     field expressions such as `f1.f0`; the names stay `f0`, `f1`, ...
     The type information of the fields has to match the tuple class
     (PORT NOTE), since .NET has a class per combination of field
     types. `IAtomicType` and `ICompositeType` stand in for Java's
     `AtomicType<?>` and `CompositeType<?>`; `GetTypeAt` returns a
     `TypeInformation`, which the caller casts.
   - ✅ core.fs foundation: `Path` (URI semantics incl. Windows
     drives, normalization and dot-segment handling as in
     `URI.normalize()`, which keeps unmatched `..`; equality, hashing
     and ordering as in `java.net.URI`, with case-insensitive scheme
     and server host; an invalid URI is an error, so the relative path
     to a file `12:30.txt` is `./12:30.txt`; `toUri()` maps to
     the `PathUri` component record), `FileSystem` abstract base with a
     scheme registry (plugins/service-loading deferred),
     `FSDataInput/OutputStream` over `System.IO.Stream`,
     `IFileStatus`/`IBlockLocation`, and the full `LocalFileSystem`.
     If a deleted directory contains links to other directories, the
     files in those are kept (PORT NOTE); Java deletes them.
     `StringUtils` DataView string I/O unblocked and added.
   - ✅ core.io: `IIOReadableWritable`, `IVersioned`,
     `ISimpleVersionedSerializer` + `SimpleVersionedSerialization`
     (version+length headers, stream and byte[] forms),
     `VersionMismatchException`, `InputStatus`, input splits
     (`IInputSplit`/`IInputSplitSource`/`IInputSplitAssigner`,
     `GenericInputSplit`, `LocatableInputSplit`). Configuration and
     DelegatingConfiguration now implement the binary `Read`/`Write`
     wire format (type tags 0–6, StringValue-encoded strings);
     UnmodifiableConfiguration blocks `Read` (documented deviation).
     `VersionedIOReadableWritable` added with the snapshot machinery, and
     `PostVersionedIOReadableWritable` with the timers of operators.
     Deferred: `SimpleVersionedSerializerTypeSerializerProxy`, split
     assigners (runtime).
   - ✅ serializer snapshots: `TypeSerializerSnapshot` (abstract class
     pair — the non-generic base replaces Java's wildcard plumbing and
     carries internal untyped bridges; `TypeSerializer` gained the
     matching non-generic base and the abstract
     `SnapshotConfiguration()`), `TypeSerializerSchemaCompatibility`,
     `SimpleTypeSerializerSnapshot`, `NestedSerializersSnapshotDelegate`,
     `CompositeTypeSerializerSnapshot` (legacy deprecated hooks not
     ported; `OuterSchemaCompatibility` hoisted; Java's raw
     `instanceof` check kept via a non-generic marker interface),
     `CompositeTypeSerializerUtil`, `TypeSerializerUtils.Snapshot`, and
     `TypeSerializerSnapshotSerializationUtil` (proxy on
     `VersionedIOReadableWritable`). Snapshot classes for all nine
     basic serializers, `ListSerializerSnapshot`,
     `MapSerializerSnapshot`, `SetSerializerSnapshot`, and
     `TupleSerializerSnapshot`. Persisted class names are portable CLR
     type names (`InstantiationUtil`: simple assembly names, no
     version/culture/key token, recursive over generic arguments), so snapshots survive assembly and runtime
     upgrades and rollbacks; streams are structurally identical to
     Java's but not byte-portable across the runtimes (PORT NOTE).
     `FlinkSerializedDataTest`, in the tests of the core and of the
     runtime, checks this with the files that Flink 1.7 to 2.2 have saved
     for Java's upgrade tests.
   - ✅ `GenericArraySerializer` + `GenericArraySerializerSnapshot`
     (component class persisted in the outer snapshot for format
     parity and validated against `typeof(C)` on read; the ctor drops
     Java's erasure-artifact `Class` param).
   - ✅ basic type comparators: `TypeComparator<T>` (non-generic base
     for Java's raw flat-comparator arrays, with `UntypedCompare` for
     extracted keys), `BasicTypeComparator<T>`, `NormalizedKeyUtil`, and
     the nine comparators (bool/byte/short/char/int/long/float/double/
     string). Hashes, orders and normalized-key bytes match Java
     (`Util.JavaPrimitives`: Java's `hashCode`, `Float/Double.compare`,
     canonical NaN bits; ordinal string order); the float/double
     serialized comparison keeps Java's IEEE-operator semantics.
   - ✅ big numbers, dates and times: the serializers with their
     snapshots, the comparators and the type information of `BigInteger`,
     `decimal` (`BigDecSerializer`), `DateOnly`, `TimeOnly`, `DateTime`
     (`LocalDateTimeSerializer`) and `DateTimeOffset`
     (`InstantSerializer`). The format is Java's with two additions (PORT
     NOTEs): a `DateTime` has one more byte for its `Kind`, a
     `DateTimeOffset` two more for its offset. As keys, values that are
     equal in .NET are equal: a kind, an offset and the trailing zeros of
     a `decimal` do not matter (PORT NOTEs). `Guid` and `TimeSpan` have a
     format of their own, as Java uses Kryo for `UUID` and `Duration`.
     Java's serializers of these types also write null; here,
     `NullSupportingSerializer<T>` does that for the nullable types, such
     as `decimal?`. Java's older dates and times (`java.util.Date`,
     `java.sql`) and `Void` have no .NET type of their own and are not
     ported.
   - ✅ enums: `EnumTypeInfo<T>`, `EnumSerializer<T>` with its snapshot,
     and `EnumComparator<T>`. As in Java, an enum is serialized as the
     position of its constant, so constants can be added and reordered
     without losing saved state. A value without a constant, such as
     `Read | Write`, is an error (PORT NOTE).
   - ✅ arrays: `PrimitiveArrayTypeInfo<T>` (`int[]`, ...),
     `BasicArrayTypeInfo<T, C>` (`string[]`, `int?[]`, ...) and
     `ObjectArrayTypeInfo<T, C>` (all others, also arrays of arrays).
     Java has a serializer and a comparator for each primitive type.
     The port has `PrimitiveArraySerializer<T>`, which converts the
     elements in blocks, and `PrimitiveArrayComparator<T>`. A `byte[]`
     is binary data, and its bytes are compared without a sign (PORT
     NOTE); `sbyte[]` has type information, too. In .NET, a serializer
     is for exactly one type, so `ConvertingSerializer` serializes an
     `int?` as an `int` (`TypeConversion`). Only the class name in its
     snapshot differs from that of the other serializer.
   - ✅ collections: `ListTypeInfo<T>`, `MapTypeInfo<TKey, TValue>`,
     `SetTypeInfo<T>`, the `Nullable...` variants of these, which type
     extraction creates, and `MultisetTypeInfo<T>`. `IList<T>`,
     `IDictionary<TKey, TValue>` and `ISet<T>` stand in for Java's
     `List`, `Map` and `Set`. The classes `List<T>`,
     `Dictionary<TKey, TValue>` and `HashSet<T>` and their other
     interfaces, such as `IEnumerable<T>` and `IReadOnlyList<T>`, are
     serialized in the same format (`TypeConversion`); Java uses Kryo
     for a class such as `ArrayList` (PORT NOTE). As in Java, the class
     of a collection behind an interface is not preserved, and neither
     is the comparer of a dictionary or set.
   - ✅ composite comparators: `CompositeTypeComparator<T>`,
     `TupleComparator<T>`, `PojoComparator<T>` and `RowComparator`. The
     last three share `KeyFieldsComparator<T>` (Java's
     `TupleComparatorBase`, whose code is repeated in its `PojoComparator`
     and `RowComparator`). Java calls the comparators of the key fields
     with erased types; the port reads each key of a tuple or POJO with
     its own type (`TupleKey`, `PojoKey`), so these keys are not boxed. A
     null or missing key of a tuple is a `NullKeyFieldException` or
     `KeyFieldOutOfBoundsException` as in Java, but an error inside the
     comparator of a field is not reported as one (PORT NOTE). A null key
     of a POJO is a `NullKeyFieldException` that names the field, where
     Java mostly fails with a `NullPointerException` (PORT NOTE). The
     normalized key ends after a field whose own normalized key does not
     decide its order (PORT NOTE). Java goes on, so records with a
     `BigDecimal` key can sort wrongly. Deferred: pair comparators.
   - ✅ key selection: `ExpressionKeys<T>` selects the fields of a POJO or
     tuple that are the key, by name (`Customer.Country`) or by position,
     and `SelectorFunctionKeys<T, TKey>` has a function that computes the
     key. Their base class `Keys` stands in for Java's `Keys<?>` (PORT
     NOTE). As in Java, the fields of a tuple are called `f0`, `f1`, ...
     in an expression, although the members are `F0`, `F1`, .... A C#
     lambda expression cannot be an `IKeySelector`, so
     `SelectorFunctionKeys` also takes a `Func` (PORT NOTE). The name of
     a field can end with an underscore, which Java takes for a wildcard
     (PORT NOTE).
   - 🟨 Value types: the `IValue`/`ICopyableValue`/`IResettableValue`/
     `INormalizableKey` interfaces and all simple values
     (`BooleanValue`, `ByteValue` over `sbyte`, `CharValue`,
     `ShortValue`, `IntValue`, `LongValue`, `FloatValue`,
     `DoubleValue`, `StringValue`, `NullValue`), incl. normalized-key
     writing on MemorySegment. Float/Double values keep Java's split
     semantics (IEEE `CompareTo`, bit-based `Equals`/hash) and print
     like `Double.toString` (`JavaPrimitives.ToString`). `StringValue`
     takes strings and StringValues where Java takes a `CharSequence`,
     and does not copy Java's bugs in `append`, `setLength` and
     `substring` (wrong position, stale hash, characters of an earlier
     value; PORT NOTEs). Each value has its serializer and snapshot
     (`IntValueSerializer`, ...), with the wire format of the
     primitive; a `NullValue` takes no bytes, and a `StringValue`
     cannot be null, so it writes its length without an offset. Each
     also has its comparator (`IntValueComparator`, ...). Custom
     values use `CopyableValueSerializer`/`CopyableValueComparator` if
     they are an `ICopyableValue`, else `ValueSerializer`/
     `ValueComparator`; their snapshots persist the type name
     (`GenericTypeSerializerSnapshot`). `ValueSerializer` copies a
     value by writing and reading it, as there is no Kryo, so a copy
     lacks fields that the value does not write (PORT NOTE). All
     comparators inherit the code of `ValueComparator`, whose
     `CompareSerialized` does not overwrite the reference as Java's
     does (PORT NOTE). `ValueTypeInfo<T>` selects the serializer and
     the comparator for a value; a subclass of a standard value gets
     those of a custom value, where Java's selection does not work
     (PORT NOTE). Deferred: `ListValue`/`MapValue` and `Record`.
   - ✅ execution config: `ExecutionConfig` with its
     `GlobalJobParameters` (which `Configuration` extends, as in Java),
     `ISerializerConfig`/`SerializerConfigImpl`, `TypeInfoFactory`, and
     the 24 options they read. These options are the start of
     `PipelineOptions`, `ExecutionOptions`, `CoreOptions`,
     `MetricOptions`, `TaskManagerOptions`, `JobManagerOptions`,
     `StateChangelogOptions` and `RestartStrategyOptions`; keys,
     defaults, old keys and enum names are Java's, so configuration
     files stay valid. Exception: Kryo is a Java library, so types and
     serializers cannot be registered for it, and `type: kryo` in
     `pipeline.serialization-config` is an error. Class names in that
     option are .NET type names with their assembly
     (`Example.Event, Example`). Deferred: `archive()` (feeds the web
     UI). The closure cleaner has no counterpart; its option has no
     effect.
   - ✅ type extraction: `TypeInformation.Of<T>()` and `TypeExtractor`
     create the type information of basic types, dates and times, enums,
     Value types, tuples, POJOs, arrays, collections and `Either`, also of
     nested ones and of subclasses. A type can have a `TypeInfoFactory`,
     specified with the `[TypeInfo]` attribute or in
     `pipeline.serialization-config`. The attribute also works on a field
     or property of a POJO. .NET knows generic types at runtime, so
     `TypeHint` and the methods that work out the types of a function are
     left out (PORT NOTE). There is no Kryo as a fallback, so every other
     type is an error that names the type and the field (PORT NOTE). A
     factory for a generic type, or for a class and its subclasses, is
     generic itself (PORT NOTE on `TypeInfoFactory<T>`).
   - ✅ POJOs: `PojoTypeInfo<T>`, `PojoSerializer<T>` with its snapshot,
     and `PojoComparator<T>`, so the fields of a POJO can be keys. The
     data of a POJO is in public fields and in properties
     with a getter and a setter, which take the place of Java's getter
     and setter methods (PORT NOTE on `PojoFieldUtils`). Records are
     created with their constructor. A class that is not a POJO is an
     error that names the reason. The port accesses the fields with
     compiled functions (`PojoFieldAccessor`), so they are not boxed.
     Fields can be added to and removed from a class without losing
     saved state, as in Java. The port also covers changes for which
     Java fails or loses values (PORT NOTEs on
     `PojoSerializerSnapshot<T>`, `PojoFieldUtils` and
     `PojoRecordFactory<T>`).
   - ✅ rows: the fields of a `Row` are only known at runtime, like the
     columns of a table, and can all be null. Its `RowKind` tells whether
     the row was added, changed or deleted. `RowTypeInfo`,
     `RowSerializer` with its snapshot, and `RowComparator` belong to it.
     The class of a row does not contain the types of its fields, so a
     program specifies them, for example with
     `Types.Row(Types.String, Types.Int)`. Without them, Java uses Kryo,
     and the port reports an error (PORT NOTE). A field can also be read
     and set with an indexer, `row["name"]` (PORT NOTE). Two mistakes of
     Java are fixed: a row with positions and names equals a row that
     lacks some of these names, and copying a row that only has names
     into another row loses its null fields (PORT NOTEs on `Row` and
     `RowSerializer`).
   - ✅ `Either<TLeft, TRight>`: a value of one of two types, with its
     `EitherTypeInfo<TLeft, TRight>`, which is also detected, and its
     `EitherSerializer<TLeft, TRight>`. The static class `Either` creates
     the values. `Left` and `Right` are the only subclasses (PORT NOTE).
   - ✅ `Types`: short names for type information, such as `Types.Int` and
     `Types.List(Types.String)`. `VOID`, `SQL_*` and `GENERIC` are left
     out, as .NET has no counterparts for these types or for Kryo, while
     `Types.Guid` and `Types.TimeSpan` are new (PORT NOTE). Deferred:
     `VARIANT` and `BITMAP`.
   - ✅ state descriptors: `ValueStateDescriptor<T>`,
     `ListStateDescriptor<T>`, `MapStateDescriptor<TKey, TValue>`,
     `ReducingStateDescriptor<T>` and
     `AggregatingStateDescriptor<TIn, TAcc, TOut>` of both generations
     (`State` and `State.V2`), with their base classes and
     `StateTtlConfig`, and the interfaces `IKeyedStateStore`,
     `IOperatorStateStore` and `ICheckpointListener`. A descriptor only
     needs the name of the state, where Java also needs a `Class` (PORT
     NOTE). State without a value returns the default of its type, so 0
     for an `int`; use `int?` to tell this from a saved 0 (PORT NOTE on
     `IValueState<T>`). Default values and queryable state are
     deprecated in Java, and left out (PORT NOTE). A
     `ReducingStateDescriptor` also takes a `Func` (PORT NOTE). Two
     descriptors with other type arguments are not equal, because these
     are two classes in .NET (PORT NOTE). Java's enum `Type` in
     `StateDescriptor` is called `StateType` (PORT NOTE). If the builder
     of a `StateTtlConfig` is used again, the configurations that it has
     already built stay as they are; in Java, they change (PORT NOTE).
     All constructors of a `ReducingStateDescriptor` reject a rich
     function, in Java only one of them (PORT NOTE).
   - ✅ functions: `IMapFunction<TIn, TOut>`,
     `IFlatMapFunction<TIn, TOut>`, `IFilterFunction<T>` and the others
     that programs still use, with their rich versions such as
     `RichMapFunction<TIn, TOut>`. A rich function has `Open` and
     `Close`. Its `IRuntimeContext` gives it its state, metrics,
     accumulators and cached files (`DistributedCache`), and tells it
     about its job and task (`IJobInfo`, `ITaskInfo`). The accumulators
     and `AbstractRuntimeUDFContext`, the base class of the contexts,
     are ported as well. Accumulators of the same name must also have the
     same element type (PORT NOTE on `AccumulatorHelper`), and a cached
     file without a name or path is an error right away (PORT NOTE on
     `DistributedCache`). Left out is what only the old batch API used:
     `CrossFunction`, `CombineFunction`, `GroupCombineFunction`, their
     rich versions, iterations, broadcast variables and
     `RuntimeUDFContext`. The methods for class loaders are left out as
     well, since .NET loads the code of a job differently (PORT NOTE on
     `IRuntimeContext`). Deferred: `PrintSinkOutputWriter`, and
     `ExternalResourceDriver` with its factory.
   - ✅ event time: an `IWatermarkStrategy<T>` assigns the timestamps of the
     events (`ITimestampAssigner<T>`) and generates the watermarks
     (`IWatermarkGenerator<T>`), optionally with idleness and watermark
     alignment. The static class `WatermarkStrategy` creates the common
     ones. The methods that take a timestamp assigner or a supplier also
     take a `Func` (PORT NOTEs). `SerializableTimestampAssigner` is left
     out, as there is no `Serializable` (PORT NOTE). The clocks that
     measure idleness (`SystemClock`, `ManualClock`) are ported as well.
     `WatermarkOutputMultiplexer` and `IndexedCombinedWatermarkStatus`
     combine the watermarks of several inputs.
   - ✅ schemas: an `ISerializationSchema<T>` turns a record into bytes, for
     example for a message queue, and an `IDeserializationSchema<T>` turns
     bytes into records. The common ones are `SimpleStringSchema`,
     `ByteArraySchema` and `TypeInformationSerializationSchema<T>`. An
     `AbstractDeserializationSchema<T>` detects the type of its records,
     also in a generic class, where Java needs a `TypeHint` (PORT NOTE).
     `IEncoder<T>`, with `SimpleStringEncoder<T>`, and `IBulkWriter<T>`
     write records into files. An `Encoding` takes the place of Java's
     `Charset`, and determines what happens to invalid text (PORT NOTE).
     `RowFieldExtractorSchema` writes a binary field of a `Row`.
   - ✅ sources: an `ISource<T, TSplit, TEnumChk>` creates an
     `ISplitEnumerator<TSplit, TCheckpoint>`, which divides the input into
     splits, and an `ISourceReader<T, TSplit>` per subtask, which reads
     them. `NumberSequenceSource` produces numbers, also up to
     `long.MaxValue`, where Java's overflow (PORT NOTE on
     `NumberSequenceIterator`). The classes that it is made of
     (`IteratorSourceReader`, `IteratorSourceEnumerator`) work for every
     `IEnumerator<T>`.
     `RateLimitedSourceReader` limits the speed of a reader with an
     `IRateLimiter<TSplit>`. Unlike in Java, the reader still gets
     completed checkpoints (PORT NOTE). `PerSecondRateLimiter` replaces
     `GuavaRateLimiter` (PORT NOTE).
   - ✅ sinks: an `ISink<TInput>` creates an `ISinkWriter<TInput>` per
     subtask, which writes the records. A sink can also be an
     `ISupportsWriterState<TInput, TWriterState>`, whose writer has state,
     or an `ISupportsCommitter<TCommittable>`, whose data becomes visible
     with a completed checkpoint. A writer can run actions in the thread
     of its task (`IMailboxExecutor`) and register timers
     (`IProcessingTimeService`). `DataStreamV2SourceUtils` and
     `DataStreamV2SinkUtils` wrap sources and sinks for the DataStream
     API v2.
   - ✅ status and result of a job: a `JobStatus` tells whether a job is
     running, has failed or is finished. A `JobExecutionResult` has the
     duration of the job as a `TimeSpan`, and the values of its
     accumulators. If the job has no accumulator of the given name,
     `GetAccumulatorResult<long>` is an error, while
     `GetAccumulatorResult<long?>` returns null (PORT NOTEs on
     `JobExecutionResult`). Deferred: the values in serialized form, which
     the runtime sends to the client.
   - ✅ checkpoint settings: `CheckpointingOptions`, `StateBackendOptions` and
     `StateRecoveryOptions` with their enums, such as `CheckpointingMode` and
     `ExternalizedCheckpointRetention`. Keys, defaults, old keys and enum
     names are Java's, so configuration files stay valid.
   - ✅ client and listeners of a job: an `IJobClient` requests the status and
     the result of a job, cancels it, or takes a savepoint. An `IJobListener`,
     an `IJobStatusHook` or an `IJobStatusChangedListener` is notified when a
     job changes. The factories of the latter are in the option
     `execution.job-status-changed-listeners`, as class names with their
     assembly (`Example.ListenerFactory, Example`). It belongs to
     `DeploymentOptions`, where only the option that is deprecated in Java
     is left out (PORT NOTE). An application, which can have several jobs,
     has an `ApplicationID` and an `ApplicationState`.
   - ✅ resources of a job's steps: a `ResourceSpec` has the CPU cores, the
     memory and the external resources, such as GPUs, that a step needs, and
     a `SlotSharingGroup` those of steps that share a slot. The CPU cores and
     GPUs are `decimal`s, and printed without exponent: `10`, where Java
     prints `1E+1` (PORT NOTE on `Resource`).
   - ✅ side outputs: `new OutputTag<string>("late")` determines the type
     information of its elements. Java needs an anonymous subclass for it.
     As in Java, tags with the same ID are equal, whatever their type is.
   - ✅ steps of a job: a `Transformation<T>` has the name, parallelism,
     resources and output type of a step, and its inputs. A
     `MissingTypeInfo<T>` stands for an output type that cannot be
     determined, until the program specifies it with a type hint. The
     transformations themselves, such as `OneInputTransformation`, follow
     with the runtime.
   - ✅ logging: the ported classes log the same messages as in Java, once a
     program has set `FlinkLogging.LoggerFactory`. When the configuration is
     logged, the values of all sensitive keys are hidden; Java overlooks keys
     that a dynamic property declares as sensitive (PORT NOTE on
     `GlobalConfiguration`). `MdcUtils` adds attributes to the messages, such
     as the ID of a job.
   - ✅ files left open: a `CloseableRegistry` or `AutoCloseableRegistry`
     closes everything that is registered. While a `FileSystemSafetyNet` is
     active, it closes the files that a function has left open. It also covers
     the code after an `await`, and the threads and tasks that the function
     starts (PORT NOTE on `FileSystemSafetyNet`). A file that nobody can close
     any more is closed right away, and logged. For this, the streams have
     finalizers, where Java has a thread of its own (PORT NOTE on
     `SafetyNetCloseableRegistry`).
   - ✅ writing files reliably: a `RecoverableFsDataOutputStream` writes to a
     hidden file, which only gets its final name when it is committed. After a
     failure, the `IRecoverableWriter` of the file system continues the file
     from the last saved state. This state has Java's format. The port has the
     writer for local files (`LocalRecoverableWriter`); the others follow with
     their file systems. Left out: `initOutPathLocalFS` and
     `initOutPathDistFS`, which only the old output formats use. Deferred: the
     factories and settings of file systems, such as limits for connections,
     and `PathsCopyingFileSystem`, which only S3 supports.
   - ⬜ next slices: the other options of the option classes as their
     subsystems are ported, `ConfigUtils.getAllConfigOptions` (needs a C#
     pattern for the erased/raw `ConfigOption` type), remaining Value types.
3. 🟨 `flink-metrics-core` — ✅ metrics API core: IMetric/MetricType,
   ICounter (+Simple/ThreadSafe counters), IGauge, IHistogram +
   HistogramStatistics, IMeter + MeterView, IView, ICharacterFilter,
   IMetricGroup + UnregisteredMetricsGroup, the groups of operators,
   sources, sinks and caches (IOperatorMetricGroup,
   ISourceReaderMetricGroup, ISinkWriterMetricGroup, ...), MetricConfig,
   and the reporter interfaces (IReporter/IMetricReporter/IScheduled/
   AbstractReporter/IMetricReporterFactory). Deferred: events/ and
   traces/ observability packages, LogicalScopeProvider consumers.
4. 🟨 `flink-datastream-api` — ✅ core programming model: the process
   functions (one-input, two-output, two-input broadcast/non-broadcast,
   apply-partition), the context hierarchy (runtime/partitioned/
   non-partitioned, job/task info, state/processing-time managers), the
   stream interfaces (non-keyed/keyed/global/broadcast with hoisted
   ProcessConfigurableAnd* companions), ICollector, the
   NoOutputUntilEndOfInput attribute and IExecutionEnvironment (the
   reflective instance loading maps to explicit factory registration).
   ✅ extensions: event-time (EventTimeExtension with the built-in
   watermark declarations, the event-time process-function family,
   extractor/strategy/generator-builder, IEventTimeManager), join
   (IJoinFunction, JoinType), and windows (window contexts with
   nullable window-state getters, the window process-function family,
   and the Global/Tumbling/Sliding/Session strategies). Reflective
   impl-delegation maps to EventTimeExtension.IImplProvider
   registration. Only BuiltinFuncs remains — pure glue over the
   implementation module, ported with it.
4. 🟨 `flink-rpc` — the calls between the parts of a cluster. The project has
   the contents of `flink-rpc-core`, and a service of its own in place of the
   one in `flink-rpc-akka`, which is based on Pekko.
   - ✅ endpoints and gateways: an `RpcEndpoint` is a part of the cluster, such
     as the JobManager. Others call it through its gateway, an interface that
     the endpoint implements and whose methods return a `Task`. An endpoint
     executes its calls one after the other, so it needs no locks. The code
     after an `await` keeps to this order on its own, and also runs if the
     endpoint has terminated in the meantime (PORT NOTE on `RpcEndpoint`). A
     `FencedRpcEndpoint` only executes calls with its fencing token.
   - ✅ calls within a process, as in Flink's `MiniCluster`:
     `IRpcSystem.Load().LocalServiceBuilder(configuration)` builds an
     `IRpcService`, which starts the endpoints and connects the gateways. The
     arguments and results of the calls are not copied. Closing the service
     stops all of its endpoints, and waits for them even if one of them fails
     (PORT NOTE on `LocalRpcService`). Whatever is still open then fails or is
     cancelled, whereas Java never completes it (PORT NOTEs on `RpcCall`,
     `MainThreadExecutor` and `LocalScheduledExecutor`). Left out is what .NET
     has no use for, such as the class loader for Pekko and
     `ScheduledFutureAdapter`.
   - ⬜ calls between machines: the messages need a format of their own, since
     Java uses its own serialization for them. This includes the functions of a
     job, which can only be copied within a process so far. Candidates for
     sending the messages are sockets with System.Threading.Channels, and gRPC.
     The other options of
     `RpcOptions`, `RpcSystem.remoteServiceBuilder`, `RpcSystem.getRpcUrl` and
     the annotation `@Local` follow then as well.
5. 🟨 `flink-runtime` — scheduler, checkpointing, network stack, state
   backends. It is by far the largest module (~3.2k files), and ported in many
   parts.
   - ✅ exchange of records within a process, for streaming jobs: a step of a
     job writes its records into the buffers of a `PipelinedResultPartition`,
     with a `RecordWriter<T>`, and the next step reads them from its
     `SingleInputGate`, with a `RecordReader<T>`. A record can span several
     buffers. Between the records, there are events, such as the
     `CheckpointBarrier`. Records and events have Java's format. The buffers of
     a step come from its `LocalBufferPool`, which shares the memory of the
     `NetworkBufferPool` with those of the other steps. If a step reads too
     slowly, the pool of the previous one runs empty, and this one has to wait.
     A `BufferDebloater` adapts the size of the buffers to the throughput. The
     buffers are arrays that the garbage collector does not move, in place of
     Java's off-heap memory (PORT NOTE on `NetworkBufferPool`). When a task is
     deployed, the `NettyShuffleEnvironment` creates its partitions and gates
     with their metrics.
   - ✅ what checkpoints need from it: a barrier can overtake records. These are
     then saved with the checkpoint (`IChannelStateWriter`), and read again
     after a restart (`RecoveredInputChannel`). The port fixes some rare cases
     in which Java loses buffers, saves records twice, or releases a partition
     that is still in use (PORT NOTEs on `ChannelStatePersister`,
     `BufferManager`, `LocalInputChannel`, `UnionResultSubpartitionView` and
     `PipelinedResultPartition`).
   - ✅ state per key, in memory: an operator keeps a value, a list, a map or a
     reduced or aggregated value for each key in the `HashMapStateBackend`, and
     its timers in priority queues. The keys are divided into key groups, so
     that the state can move to other instances of the operator if their number
     changes. Java uses the `hashCode` of a key for this. In .NET, it would
     differ from process to process, so the port computes it from the content of
     the key (PORT NOTE on `ContentEqualityComparer`). The result is that of
     Java for all types that Java has as well, except for rows with arrays of a
     primitive type. A class needs no `Equals` to be a key, and its own one is
     not used. Keys that would have another hash code after they have been
     restored are refused: rows that only have names (`Row.WithNames()`), and
     sets that are declared as an `IEnumerable<T>` or a similar type.
   - ✅ state that expires (`StateTtlConfig`): it is removed when it is read,
     when a snapshot is taken, or bit by bit while other state is accessed. State
     that is restored can start or stop to expire, and change from `int` to
     `int?` (PORT NOTE on `RestoredStateConverter`).
   - ✅ checkpoints and savepoints of state: the operator continues while a
     snapshot is written, since the `CopyOnWriteStateMap` keeps the old values
     until then. A snapshot is stored in files (`FileSystemCheckpointStorage`)
     or, if it is small, in memory (`JobManagerCheckpointStorage`). The formats
     are Java's, except for the names of the classes. The types of restored state
     come from the snapshots of its serializers, since .NET knows generic types
     at runtime (PORT NOTE on `RegisteredStateMetaInfoBase`). If a snapshot is
     cancelled, the port deletes all of its files, whereas Java leaves some of
     them behind (PORT NOTEs on `AsyncSnapshotCallable` and
     `StateSnapshotContextSynchronousImpl`).
   - ✅ state of an operator: lists, which are divided among its instances or
     go to each of them, and broadcast state (`DefaultOperatorStateBackend`).
     `RoundRobinOperatorStateRepartitioner` distributes them if the number of
     instances changes. The elements keep their order (PORT NOTE).
   - The port fixes cases in which Java loses state, finds it twice or cannot
     take the next checkpoint (PORT NOTEs on `CopyOnWriteStateMap`,
     `SavepointValueFormat`, `StateTable`, `DefaultOperatorStateBackend`,
     `TtlReduceFunction` and `TtlReducingState`).
   - ✅ elements of a stream, as operators exchange them: records with a
     timestamp (`StreamRecord<T>`), watermarks, latency markers and so on, with
     the `StreamElementSerializer<T>`. The `StatusWatermarkValve` combines the
     watermarks of several inputs.
   - ✅ timers: an operator registers timers for the current key, in event time
     or in processing time, with an `IInternalTimerService<TNamespace>`. The
     `InternalTimeServiceManagerImpl<TKey>` keeps them in the priority queues of
     the state backend, whose snapshots contain them. For other backends, they
     can be saved as raw keyed state. The timers in processing time fire in a
     `TimerThread` like that of the RPC layer (`SystemProcessingTimeService`).
     Restored timers whose operator has not asked for them yet are part of the
     next snapshot (PORT NOTE on `InternalTimerServiceImpl`). The heap stores the
     times next to the timers, which makes it faster (PORT NOTE on
     `INumericPriorityComparator<T>`).
   - ✅ how operators get and save their state: a
     `StreamTaskStateInitializerImpl` creates the state backends and timers of an
     operator, and restores them from its part of a checkpoint
     (`OperatorSubtaskState`), or from a local copy if there is one. The
     `StreamOperatorStateHandler` takes the snapshots and cleans up if one fails.
     An operator can also write bytes itself (raw state), as key groups or as
     partitions that are divided among its instances.
   - ✅ operators: an operator calls the function of a step for each record, and
     connects it with its state, timers, side outputs and metrics. There are
     operators for the simple functions, such as `IMapFunction<TIn, TOut>` and
     `IReduceFunction<T>`, and for the process functions, such as
     `KeyedProcessFunction<TKey, TIn, TOut>`. With two inputs, a function can
     share state between them (`CoProcessFunction<TIn1, TIn2, TOut>`), get the
     records of one input in all parallel instances
     (`BroadcastProcessFunction<TIn1, TIn2, TOut>`), or join the records whose
     timestamps are close to each other
     (`ProcessJoinFunction<TIn1, TIn2, TOut>`). The
     `TimestampsAndWatermarksOperator<T>` runs a watermark strategy. Other
     operators derive from `AbstractStreamOperator<TOut>` or
     `AbstractUdfStreamOperator<TOut, TFunction>`. A function that is an
     `ICheckpointedFunction` saves and restores the state of its operator itself.
   - The `StreamConfig` has the settings of an operator. Each parallel instance
     gets its own copy of the operator and its function from it (PORT NOTE on
     `StreamConfig`).
   - The port fixes cases in which Java's operators give a record without a
     timestamp the smallest possible one, do not close a function, or do not give
     it its runtime context (PORT NOTEs on `ProcessedElement`,
     `AbstractUdfStreamOperator<TOut, TFunction>` and
     `AbstractStreamOperator<TOut>`).
   - ✅ metrics of tasks and operators: the groups of a TaskManager with its
     jobs, tasks and operators, with configurable scopes (`metrics.scope.*`),
     and statistics about latency (`LatencyStats`). ⬜ still missing: the
     registry that passes metrics to reporters, the groups of the JobManager,
     and the service that the web UI asks for metrics.
   - ✅ mailbox: all code of a task runs in one thread. In a loop, the
     `MailboxProcessor` processes the next record and executes the mails that
     others have put into the mailbox of the task, such as a timer or a
     checkpoint. An operator that waits for something lets the mails of the
     operators after it run in the meantime (`IMailboxExecutor.Yield`).
   - ✅ connections of operators: a `StreamPartitioner` selects the instance of
     the next step that gets a record, for example by its key
     (`KeyGroupStreamPartitioner<T, TKey>`) or in turn (`RebalancePartitioner`).
     The `StreamConfig` of an operator has its outputs to other tasks
     (`NonChainedOutput`) and to the operators of the same chain (`StreamEdge`).
   - ✅ events of operators: an operator that is created with a factory can
     exchange events with its coordinator (`IOperatorEventDispatcher`).
   - ✅ chain of operators: the `RegularOperatorChain<TOut, TOperator>` of a
     task creates its operators from the `StreamConfig` and calls them directly
     one after the other. It opens and closes them, tells them about
     checkpoints, and sends their results to other tasks
     (`RecordWriterOutput<TOut>`). Mistakes in the configuration, such as an
     operator that can't read the records of the previous one, are found when
     the chain is created.
   - ✅ alignment of checkpoints: a task saves its state when it has received
     the barrier of a checkpoint from all channels. The
     `SingleCheckpointBarrierHandler` does not read the channels that have
     already sent it until then (aligned), lets the barriers overtake the
     records (unaligned), or switches from the first to the second if it takes
     too long. With `CheckpointingMode.AtLeastOnce`, the
     `CheckpointBarrierTracker` only counts the barriers.
   - ✅ inputs of a task: a `StreamTaskNetworkInput<T>` reads the records of all
     its channels and combines their watermarks. The
     `StreamMultipleInputProcessor` reads several inputs in turn, or as the
     operator selects them (`IInputSelectable`).
   - ✅ checkpoints of a task: the `SubtaskCheckpointCoordinatorImpl` sends the
     barrier on, lets all operators take a snapshot of their state, and writes
     the state in the background (`AsyncCheckpointRunnable`). The result goes
     to the `ITaskStateManager`.
   - ✅ chain of operators as a task: a `StreamTask<TOut, TOperator>` restores
     the state of its operators, reads their input, fires their timers and takes
     their checkpoints, all in its mailbox. At its end, it waits until its last
     records are part of a checkpoint. It also closes everything if it fails or
     is cancelled. The `OneInputStreamTask<TIn, TOut>` is for operators with one
     input, the `TwoInputStreamTask<TIn1, TIn2, TOut>` for those with two. A
     background part of a checkpoint that is stuck does not hold up the next
     checkpoint, and a task that is cancelled early closes all its operators
     (PORT NOTEs on `StreamTask`).
   - ✅ tasks: a `RuntimeTask` (Java's `Task`) runs such a chain in a thread of
     its own. It creates its partitions and gates, reports its state to the
     `ITaskManagerActions`, and releases everything at the end. If it is
     cancelled, its thread is interrupted until it ends. In .NET, this does not
     end every kind of waiting, such as reading from a network connection. The
     runtime context of a function therefore also has a `CancellationToken`, an
     addition of the port (PORT NOTE on `IRuntimeContext`). If a function fails
     and its `Close` method fails as well, Java ends the process with all its
     other tasks. In the port, only this task fails (PORT NOTE on `RuntimeTask`).
   - ✅ sources in a job: a `SourceOperator<TOut, TSplit>` reads the records of
     an `ISourceReader<T, TSplit>`, creates their timestamps and watermarks, also
     per split, and keeps the splits in its state. It waits, or pauses single
     splits, while it is too far ahead of the other sources in event time. The
     `SourceOperatorStreamTask<T>` runs it as the first operator of a chain.
     Readers can also start checkpoints themselves
     (`IExternallyInducedSourceReader<T, TSplit>`). There are three differences
     from Java, each with a PORT NOTE: a source that is drained while it waits
     for its first checkpoint ends its data only once. If the future of a reader
     fails, only its task fails, and not the whole process. And if a reader gets
     to a checkpoint that has already been aborted, the source goes on. In Java,
     it is never read again.
   - ⬜ still missing for tasks: unaligned checkpoints, because the records that
     a barrier overtakes cannot be saved yet. A task refuses to start with them.
     The files of the distributed cache (`FileCache`), managed memory, and the
     service that starts the tasks of a TaskManager in its slots
     (`TaskExecutor`). Inputs that are sorted, input splits and broadcast
     variables, as batch jobs use them.
   - ⬜ still missing for operators: windows; the operators of sinks, of
     asynchronous calls and of whole partitions; operators with more than two
     inputs (`AbstractStreamOperatorV2`), and sources that are chained to them;
     watermarks that a program declares itself; and the coordinators, which
     control the parallel instances of an operator, and assign the splits of a
     source.
   - ⬜ still missing for state: the state backends that keep state on disk
     (RocksDB, ForSt), with incremental checkpoints and shared files; the
     changelog; the asynchronous access to state (`State.V2`); compressed
     checkpoints (Snappy); local recovery; the merging of files; queryable
     state; and metrics about the latency and size of state.
   - ⬜ still missing in the exchange of records: partitions in files, as batch
     jobs use them, with compression and tiered storage; channels to other
     machines (Netty → System.IO.Pipelines/Kestrel transport), including those
     whose partition is not known yet (`UnknownInputChannel`).
   - Notes for the next parts: the executors of the runtime have to suppress the
     flow of the execution context (`ExecutionContext.SuppressFlow`). Otherwise,
     the `FileSystemSafetyNet` of a task would also close files of the runtime.
     The process of a TaskManager should use the server garbage collector: a job
     with a million keys runs almost twice as fast with it, and its state is
     restored in half the time. When a job is cancelled, the JobManager has to
     release the partitions of the tasks that have already finished. Nobody else
     does this if their consumers have not requested them yet.
6. ⬜ `flink-streaming-java`, `flink-clients`, `flink-table/*`.

Non-goals for now: Scala APIs, YARN/Mesos deployments, the web UI, and
connectors living outside this repository.
