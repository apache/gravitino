/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.spark.connector.catalog;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.exceptions.ForbiddenException;
import org.apache.gravitino.function.Function;
import org.apache.gravitino.function.FunctionCatalog;
import org.apache.gravitino.function.FunctionDefinition;
import org.apache.gravitino.function.FunctionDefinitions;
import org.apache.gravitino.function.FunctionImpl;
import org.apache.gravitino.function.FunctionImpls;
import org.apache.gravitino.function.FunctionParam;
import org.apache.gravitino.function.FunctionParams;
import org.apache.gravitino.rel.expressions.literals.Literals;
import org.apache.gravitino.rel.types.Type;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.spark.connector.PropertiesConverter;
import org.apache.gravitino.spark.connector.SparkTransformConverter;
import org.apache.gravitino.spark.connector.SparkTypeConverter;
import org.apache.gravitino.spark.connector.functions.StringLengthFunction;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.util.CharVarcharUtils;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.functions.BoundFunction;
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestBaseCatalogFunctions {

  private static final String SCHEMA = "db";
  private static final FunctionImpl SPARK_SQL =
      FunctionImpls.ofSql(FunctionImpl.RuntimeType.SPARK, "x + 1");
  private static final FunctionImpl SPARK_JAVA =
      FunctionImpls.ofJava(FunctionImpl.RuntimeType.SPARK, TestSparkFunction.class.getName());
  private static final FunctionImpl TRINO_SQL =
      FunctionImpls.ofSql(FunctionImpl.RuntimeType.TRINO, "x + 1");

  private FunctionCatalog functionCatalog;
  private BaseCatalog catalog;

  @BeforeAll
  static void initCatalogManager() {
    GravitinoClient gravitinoClient = mock(GravitinoClient.class);
    GravitinoCatalogManager.create(new SparkConf(false), "user", identity -> gravitinoClient);
  }

  @AfterAll
  static void cleanupCatalogManager() {
    GravitinoCatalogManager.get().close();
  }

  @BeforeEach
  void setUp() {
    Catalog gravitinoCatalog = mock(Catalog.class);
    functionCatalog = mock(FunctionCatalog.class);
    when(gravitinoCatalog.asFunctionCatalog()).thenReturn(functionCatalog);
    catalog = new FunctionTestCatalog(gravitinoCatalog);
  }

  @Test
  void testListFunctionsOnlyListsSparkJavaFunctions() throws Exception {
    Function[] functions =
        new Function[] {
          function("java_fn", SPARK_JAVA),
          function("sql_fn", SPARK_SQL),
          function("trino_fn", TRINO_SQL),
          function("mixed_fn", SPARK_SQL, SPARK_JAVA)
        };
    when(functionCatalog.listFunctionInfos(Namespace.of(SCHEMA))).thenReturn(functions);

    Identifier[] identifiers = catalog.listFunctions(new String[] {SCHEMA});

    assertArrayEquals(
        new Identifier[] {
          Identifier.of(new String[] {SCHEMA}, "java_fn"),
          Identifier.of(new String[] {SCHEMA}, "mixed_fn")
        },
        identifiers);
  }

  @Test
  void testLoadFunctionUsesJavaImplAfterNonJavaImpl() throws Exception {
    Function function = function("mixed_fn", SPARK_SQL, SPARK_JAVA);
    when(functionCatalog.getFunction(NameIdentifier.of(SCHEMA, "mixed_fn"))).thenReturn(function);

    UnboundFunction loaded = catalog.loadFunction(Identifier.of(new String[] {SCHEMA}, "mixed_fn"));

    assertEquals(TestSparkFunction.class, loaded.getClass());
  }

  @Test
  void testLoadFunctionWithoutSparkJavaImplThrowsNoSuchFunction() {
    Function function = function("sql_fn", SPARK_SQL);
    when(functionCatalog.getFunction(NameIdentifier.of(SCHEMA, "sql_fn"))).thenReturn(function);

    assertThrows(
        NoSuchFunctionException.class,
        () -> catalog.loadFunction(Identifier.of(new String[] {SCHEMA}, "sql_fn")));
  }

  private static Function function(String name, FunctionImpl... impls) {
    FunctionDefinition definition = mock(FunctionDefinition.class);
    when(definition.impls()).thenReturn(impls);
    Function function = mock(Function.class);
    when(function.name()).thenReturn(name);
    when(function.definitions()).thenReturn(new FunctionDefinition[] {definition});
    return function;
  }

  @Test
  void testCaseSensitiveLookupAndFoldedNameCollision() {
    Identifier requested = Identifier.of(new String[] {SCHEMA}, "casemix");
    NameIdentifier lower = NameIdentifier.of(SCHEMA, requested.name());
    when(functionCatalog.getFunction(lower))
        .thenThrow(new org.apache.gravitino.exceptions.NoSuchFunctionException("missing"));
    Namespace namespace = Namespace.of(SCHEMA);
    when(functionCatalog.listFunctions(namespace))
        .thenReturn(
            new NameIdentifier[] {
              NameIdentifier.of(SCHEMA, "CaseMix"), NameIdentifier.of(SCHEMA, "CASEMIX")
            });
    SQLConf conf = SQLConf.get();
    String key = "spark.sql.caseSensitive";
    String original = conf.getConfString(key);
    try {
      conf.setConfString(key, "true");
      assertThrows(NoSuchFunctionException.class, () -> catalog.loadFunction(requested));
      verify(functionCatalog, never()).listFunctions(namespace);
      conf.setConfString(key, "false");
      assertTrue(
          assertThrows(IllegalArgumentException.class, () -> catalog.loadFunction(requested))
              .getMessage()
              .contains("ambiguous"));
    } finally {
      conf.setConfString(key, original);
    }
  }

  @Test
  void testDeniedLookupRequiresServerResolution() throws Exception {
    Identifier requested = Identifier.of(new String[] {SCHEMA}, "casemix");
    NameIdentifier lower = NameIdentifier.of(SCHEMA, requested.name());
    NameIdentifier mixed = NameIdentifier.of(SCHEMA, "CaseMix");
    when(functionCatalog.getFunction(lower)).thenThrow(new ForbiddenException("denied"));
    when(functionCatalog.listFunctionCandidates(lower))
        .thenThrow(new UnsupportedOperationException())
        .thenReturn(new NameIdentifier[0])
        .thenReturn(new NameIdentifier[] {lower})
        .thenReturn(new NameIdentifier[] {mixed});
    Function visible = function("CaseMix", SPARK_JAVA);
    when(functionCatalog.getFunction(mixed)).thenReturn(visible);
    assertThrows(ForbiddenException.class, () -> catalog.loadFunction(requested));
    assertThrows(ForbiddenException.class, () -> catalog.loadFunction(requested));
    assertThrows(ForbiddenException.class, () -> catalog.loadFunction(requested));
    verify(functionCatalog, never()).getFunction(mixed);
    assertEquals(TestSparkFunction.class, catalog.loadFunction(requested).getClass());
    verify(functionCatalog, never()).listFunctions(lower.namespace());
  }

  @Test
  void testOverloadsWithSameArity() throws Exception {
    NameIdentifier registered = NameIdentifier.of(SCHEMA, "typed");
    Function function = mock(Function.class);
    when(function.name()).thenReturn(registered.name());
    FunctionDefinition text = definition(StringLengthFunction.class, Types.StringType.get());
    // An invalid class in an unrelated overload must not be loaded when binding the string
    // overload.
    FunctionDefinition integer = definition(String.class, Types.IntegerType.get());
    FunctionDefinition time = definition(String.class, Types.TimeType.get());
    when(function.definitions()).thenReturn(new FunctionDefinition[] {integer, time, text});
    when(functionCatalog.getFunction(registered)).thenReturn(function);
    Identifier requested = Identifier.of(new String[] {SCHEMA}, registered.name());
    UnboundFunction loaded = catalog.loadFunction(requested);
    StructType stringInput = new StructType().add("s", DataTypes.StringType);
    assertEquals(DataTypes.IntegerType, loaded.bind(stringInput).resultType());
    assertThrows(
        UnsupportedOperationException.class,
        () -> loaded.bind(new StructType().add("d", DataTypes.DoubleType)));
    assertThrows(UnsupportedOperationException.class, () -> loaded.bind(new StructType()));
    // UUID and STRING both map to Spark STRING.
    FunctionDefinition uuid = definition(String.class, Types.UUIDType.get());
    when(function.definitions()).thenReturn(new FunctionDefinition[] {text, uuid});
    assertTrue(
        assertThrows(
                UnsupportedOperationException.class,
                () -> catalog.loadFunction(requested).bind(stringInput))
            .getMessage()
            .contains("Ambiguous"));
  }

  @Test
  void testCharacterOverloadsUseStringExpressions() {
    FunctionDefinition integer = definition(IncrementFunction.class, Types.IntegerType.get());
    FunctionDefinition varchar = definition(StringLengthFunction.class, Types.VarCharType.of(20));
    FunctionDefinition fixed = definition(StringLengthFunction.class, Types.FixedCharType.of(10));
    StructType input = new StructType().add("s", DataTypes.StringType);
    for (FunctionDefinition character : new FunctionDefinition[] {varchar, fixed}) {
      UnboundFunction function =
          new SparkFunctionOverloads(
              "f",
              Map.of(
                  character, StringLengthFunction.class.getName(),
                  integer, IncrementFunction.class.getName()));
      assertArrayEquals(new DataType[] {DataTypes.StringType}, function.bind(input).inputTypes());
    }

    UnboundFunction ambiguous =
        new SparkFunctionOverloads(
            "f",
            Map.of(
                fixed, StringLengthFunction.class.getName(),
                varchar, StringLengthFunction.class.getName()));
    assertTrue(
        assertThrows(UnsupportedOperationException.class, () -> ambiguous.bind(input))
            .getMessage()
            .contains("Ambiguous"));
  }

  @Test
  void testIntegerOverloadDoesNotInvokeCharacterCast() {
    UnboundFunction function =
        new SparkFunctionOverloads(
            "f",
            Map.of(
                definition(IncrementFunction.class, Types.IntegerType.get()),
                    IncrementFunction.class.getName(),
                definition(CharacterFunction.class, Types.VarCharType.of(20)),
                    CharacterFunction.class.getName()));
    StructType input = new StructType().add("i", DataTypes.IntegerType);
    try (var utils = mockStatic(CharVarcharUtils.class, Mockito.CALLS_REAL_METHODS)) {
      assertArrayEquals(new DataType[] {DataTypes.IntegerType}, function.bind(input).inputTypes());
      utils.verify(
          () -> CharVarcharUtils.replaceCharVarcharWithStringForCast(Mockito.any()), never());
    }
  }

  @Test
  void testCharacterOverloadsFollowSparkCastTypes() throws Exception {
    try (SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("spark-character-overloads")
            .config("spark.ui.enabled", "false")
            .getOrCreate()) {
      UnboundFunction function =
          new SparkFunctionOverloads(
              "f",
              Map.of(
                  definition(CharacterFunction.class, Types.VarCharType.of(20)),
                      CharacterFunction.class.getName(),
                  definition(IncrementFunction.class, Types.IntegerType.get()),
                      IncrementFunction.class.getName()));
      String key = "spark.sql.preserveCharVarcharTypeInfo";
      spark.conf().set(key, "true");
      StructType input = spark.sql("SELECT CAST('abc' AS VARCHAR(20))").schema();
      DataType expected =
          spark.version().startsWith("4.")
              ? new SparkTypeConverter().toSparkType(Types.VarCharType.of(20))
              : DataTypes.StringType;
      assertEquals(expected, input.fields()[0].dataType());
      assertArrayEquals(new DataType[] {expected}, function.bind(input).inputTypes());
      spark.conf().set(key, "false");
      StructType plain = spark.sql("SELECT CAST('abc' AS VARCHAR(20))").schema();
      assertArrayEquals(new DataType[] {DataTypes.StringType}, function.bind(plain).inputTypes());
    }
  }

  /** Reports the expression type that Spark passed to the selected character overload. */
  public static class CharacterFunction extends TestSparkFunction {
    @Override
    public BoundFunction bind(StructType inputType) {
      BoundFunction bound = mock(BoundFunction.class);
      when(bound.inputTypes()).thenReturn(new DataType[] {inputType.fields()[0].dataType()});
      return bound;
    }
  }

  @Test
  void testOverloadWithTrailingDefault() {
    FunctionDefinition optional =
        FunctionDefinitions.of(
            new FunctionParam[] {
              FunctionParams.of("x", Types.IntegerType.get()),
              FunctionParams.of("y", Types.IntegerType.get(), null, Literals.integerLiteral(1))
            },
            Types.IntegerType.get(),
            new FunctionImpl[] {
              FunctionImpls.ofJava(
                  FunctionImpl.RuntimeType.SPARK, OptionalAddFunction.class.getName())
            });
    FunctionDefinition text = definition(StringLengthFunction.class, Types.StringType.get());
    UnboundFunction loaded =
        new SparkFunctionOverloads(
            "f",
            Map.of(
                optional,
                OptionalAddFunction.class.getName(),
                text,
                StringLengthFunction.class.getName()));
    StructType one = new StructType().add("x", DataTypes.IntegerType);
    assertEquals(IncrementFunction.class, loaded.bind(one).getClass());
    assertEquals(AddFunction.class, loaded.bind(one.add("y", DataTypes.IntegerType)).getClass());
    assertEquals(
        DataTypes.IntegerType,
        loaded.bind(new StructType().add("x", DataTypes.StringType)).resultType());
    assertThrows(UnsupportedOperationException.class, () -> loaded.bind(new StructType()));
  }

  /** Binds the omitted second argument to the default increment of one. */
  public static class OptionalAddFunction extends TestSparkFunction {
    @Override
    public BoundFunction bind(StructType inputType) {
      return inputType.size() == 1 ? new IncrementFunction() : new AddFunction();
    }
  }

  @Test
  void testBinaryOverloadAtExactName() throws Exception {
    SqlFunctionCatalog registered = new SqlFunctionCatalog();
    UnboundFunction function =
        registered.loadFunction(Identifier.of(new String[] {SCHEMA}, "CaseMix"));
    StructType arguments =
        new StructType().add("x", DataTypes.IntegerType).add("y", DataTypes.IntegerType);
    assertArrayEquals(
        new DataType[] {DataTypes.IntegerType, DataTypes.IntegerType},
        function.bind(arguments).inputTypes());
  }

  @Test
  void testSparkSqlResolvesFoldedNameAndOverloads() throws Exception {
    try (SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("spark-udf-resolution")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.caseSensitive", "false")
            .config("spark.sql.catalog.udfs", SqlFunctionCatalog.class.getName())
            .getOrCreate()) {
      String listed = spark.sql("SHOW USER FUNCTIONS IN udfs.db").first().getString(0);
      assertTrue(listed.endsWith("CaseMix"), listed);
      Row result = spark.sql("SELECT udfs.db.casemix(41), udfs.db.casemix(10, 5)").first();
      assertEquals(42, result.getInt(0));
      assertEquals(15, result.getInt(1));
      Row length = spark.sql("SELECT udfs.db.casemix(CAST('abc' AS VARCHAR(20)))").first();
      assertEquals(3, length.getInt(0));
    }
  }

  private static FunctionDefinition definition(Class<?> implementation, Type... types) {
    FunctionParam[] params = new FunctionParam[types.length];
    for (int i = 0; i < types.length; i++) {
      params[i] = FunctionParams.of("arg" + i, types[i]);
    }
    return FunctionDefinitions.of(
        params,
        Types.IntegerType.get(),
        new FunctionImpl[] {
          FunctionImpls.ofJava(FunctionImpl.RuntimeType.SPARK, implementation.getName())
        });
  }

  /** Test catalog that Spark SQL can load by class name. */
  public static class SqlFunctionCatalog extends FunctionTestCatalog {
    /** Creates the catalog with the registered CaseMix overloads. */
    public SqlFunctionCatalog() {
      super(registeredFunctions());
    }

    private static Catalog registeredFunctions() {
      Catalog catalog = mock(Catalog.class);
      FunctionCatalog functions = mock(FunctionCatalog.class);
      when(catalog.asFunctionCatalog()).thenReturn(functions);
      NameIdentifier registered = NameIdentifier.of(SCHEMA, "CaseMix");
      when(functions.listFunctions(Namespace.of(SCHEMA)))
          .thenReturn(new NameIdentifier[] {registered});
      when(functions.getFunction(NameIdentifier.of(SCHEMA, "casemix")))
          .thenThrow(new org.apache.gravitino.exceptions.NoSuchFunctionException("missing"));
      Function function = mock(Function.class);
      when(function.name()).thenReturn(registered.name());
      FunctionDefinition unary = definition(IncrementFunction.class, Types.IntegerType.get());
      FunctionDefinition binary =
          definition(AddFunction.class, Types.IntegerType.get(), Types.IntegerType.get());
      FunctionDefinition text = definition(StringLengthFunction.class, Types.VarCharType.of(20));
      when(function.definitions()).thenReturn(new FunctionDefinition[] {unary, binary, text});
      when(functions.listFunctionInfos(Namespace.of(SCHEMA))).thenReturn(new Function[] {function});
      when(functions.getFunction(registered)).thenReturn(function);
      return catalog;
    }

    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {}

    @Override
    public String name() {
      return "udfs";
    }
  }

  /** Unary implementation used with the binary overload in Spark SQL. */
  public static class IncrementFunction extends AddFunction {
    @Override
    public DataType[] inputTypes() {
      return new DataType[] {DataTypes.IntegerType};
    }

    /** Increments the SQL argument. */
    public static int invoke(int value) {
      return value + 1;
    }
  }

  /** Binary implementation used to verify overload selection through Spark SQL. */
  public static class AddFunction extends TestSparkFunction implements ScalarFunction<Integer> {
    @Override
    public BoundFunction bind(StructType inputType) {
      return this;
    }

    @Override
    public DataType[] inputTypes() {
      return new DataType[] {DataTypes.IntegerType, DataTypes.IntegerType};
    }

    @Override
    public DataType resultType() {
      return DataTypes.IntegerType;
    }

    /** Adds the two SQL arguments. */
    public static int invoke(int left, int right) {
      return left + right;
    }
  }

  private static class FunctionTestCatalog extends BaseCatalog {

    private final Catalog gravitinoCatalog;

    private FunctionTestCatalog(Catalog gravitinoCatalog) {
      this.gravitinoCatalog = gravitinoCatalog;
    }

    @Override
    protected Catalog gravitinoCatalog() {
      return gravitinoCatalog;
    }

    @Override
    protected TableCatalog createAndInitSparkCatalog(
        String name, CaseInsensitiveStringMap options, Map<String, String> properties) {
      return null;
    }

    @Override
    protected Table createSparkTable(
        Identifier identifier,
        org.apache.gravitino.rel.Table gravitinoTable,
        Table sparkTable,
        TableCatalog sparkCatalog,
        PropertiesConverter propertiesConverter,
        SparkTransformConverter sparkTransformConverter,
        SparkTypeConverter sparkTypeConverter) {
      return null;
    }

    @Override
    protected PropertiesConverter getPropertiesConverter() {
      return null;
    }

    @Override
    protected SparkTransformConverter getSparkTransformConverter() {
      return null;
    }
  }

  public static class TestSparkFunction implements UnboundFunction {
    @Override
    public BoundFunction bind(StructType inputType) {
      return null;
    }

    @Override
    public String description() {
      return "test";
    }

    @Override
    public String name() {
      return "test";
    }
  }
}
