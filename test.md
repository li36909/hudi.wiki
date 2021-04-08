Welcome to the hudi wiki!
1、hudi-client/hudi-client-common/src/main/java/org/apache/hudi/table/action/commit/AbstractMergeHelper.java
if (externalSchemaTransformation || baseFile.getBootstrapBaseFile().isPresent()) {

2、hudi-client/hudi-spark-client/src/main/java/org/apache/hudi/table/action/bootstrap/SparkBootstrapCommitActionExecutor.java
avroSchema = new AvroSchemaConverter(table.getHadoopConf()).convert(parquetSchema);

3、hudi-common/src/main/java/org/apache/hudi/avro/HoodieAvroUtils.java
 import java.io.InputStream;
 import java.io.OutputStream;
 import java.nio.ByteBuffer;
+import java.nio.ByteOrder;
 import java.nio.charset.StandardCharsets;
 import java.time.LocalDate;
 import java.util.ArrayList;
@@ -77,6 +78,11 @@ public class HoodieAvroUtils {
   private static String INVALID_AVRO_CHARS_IN_NAMES = "[^A-Za-z0-9_]";
   private static String INVALID_AVRO_FIRST_CHAR_IN_NAMES = "[^A-Za-z_]";
   private static String MASK_FOR_INVALID_CHARS_IN_NAMES = "__";
+  private static final int JULIAN_DAY_OF_EPOCH = 2440588;
+  private static final long SECONDS_PER_DAY = 60 * 60 * 24L;
+  private static final long MICROS_PER_MILLIS = 1000L;
+  private static final long MILLIS_PER_SECOND = 1000L;
+  private static final long MICROS_PER_SECOND = MICROS_PER_MILLIS * MILLIS_PER_SECOND;

+  private static long fromJulianDay(int day, long nanoseconds) {
+    long seconds = (long)(day - JULIAN_DAY_OF_EPOCH) * SECONDS_PER_DAY;
+    return seconds * MICROS_PER_SECOND + nanoseconds / 1000L;
+  }
+
+  private static boolean isFixed(Schema schema) {
+    if (schema.getType() == Schema.Type.FIXED && schema.getName().equalsIgnoreCase("int96")) {
+      return true;
+    }
+    if (schema.getType() == Schema.Type.UNION) {
+      for (Schema optionSchema : schema.getTypes()) {
+        if (optionSchema.getType() == Schema.Type.FIXED
+            && optionSchema.getName().equalsIgnoreCase("int96")) {
+          return true;
+        }
+      }
+    }
+    return false;
+  }
+
+  private static Long fixedToLong(GenericData.Fixed value) {
+    ByteBuffer buf = ByteBuffer.wrap(value.bytes()).order(ByteOrder.LITTLE_ENDIAN);
+    long timeOfDayNanos = buf.getLong();
+    int julianDay = buf.getInt();
+    long rawTime = fromJulianDay(julianDay, timeOfDayNanos);
+    // TODO: we don't hava timezone information now, need to support timezone later
+    return rawTime;
+  }
+

   public static GenericRecord stitchRecords(GenericRecord left, GenericRecord right, Schema stitchedSchema) {
     GenericRecord result = new Record(stitchedSchema);
     for (Schema.Field f : left.getSchema().getFields()) {
       result.put(f.name(), left.get(f.name()));
     }
     for (Schema.Field f : right.getSchema().getFields()) {
-      result.put(f.name(), right.get(f.name()));
+      Object value = right.get(f.name());
+      if (isFixed(f.schema())) {
+        value = fixedToLong((GenericData.Fixed)value);
+      }
+      result.put(f.name(), value);
     }
     return result;
   }

5、hudi-spark-datasource/hudi-spark/src/test/scala/org/apache/hudi/functional/TestDataSourceForBootstrap.scala
+import java.io.File
+import java.sql.Timestamp
+
 import collection.JavaConverters._
 import org.apache.hadoop.fs.FileSystem
 import org.apache.hudi.bootstrap.SparkParquetBootstrapDataProvider
 import org.apache.hudi.client.TestBootstrap
 import org.apache.hudi.client.bootstrap.selector.FullRecordBootstrapModeSelector
-import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, HoodieDataSourceHelpers}
+import org.apache.hudi.{DataSourceReadOptions, DataSourceWriteOptions, HoodieDataSourceHelpers, TestSparkUtils}
 import org.apache.hudi.common.fs.FSUtils
 import org.apache.hudi.common.table.timeline.HoodieTimeline
 import org.apache.hudi.config.{HoodieBootstrapConfig, HoodieCompactionConfig, HoodieWriteConfig}
 import org.apache.hudi.keygen.SimpleKeyGenerator
 import org.apache.spark.api.java.JavaSparkContext
 import org.apache.spark.sql.functions.{col, lit}
-import org.apache.spark.sql.{SaveMode, SparkSession}
-import org.junit.jupiter.api.Assertions.assertEquals
+import org.apache.spark.sql.{Row, SaveMode, SparkSession}
+import org.junit.jupiter.api.Assertions.{assertArrayEquals, assertEquals}
 import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
 import org.junit.jupiter.api.io.TempDir
-
 import java.time.Instant
 import java.util.Collections

+import org.apache.hudi.keygen.constant.KeyGeneratorOptions
+import org.apache.spark.sql.catalyst.TableIdentifier
+import org.scalatest.Matchers.assertResult
+

   var spark: SparkSession = _
@@ -69,6 +75,7 @@ class TestDataSourceForBootstrap {
       .appName("Hoodie Datasource test")
       .master("local[2]")
       .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
+      .config("spark.default.parallelism", 1)
       .getOrCreate
     basePath = tempDir.toAbsolutePath.toString + "/base"
     srcPath = tempDir.toAbsolutePath.toString + "/src"


+  @Test def testBootStrapPattitionTableWithTimeStamp(): Unit = {
+    new TestSparkUtils(spark).withTable("t1", "t2") {
+      try {
+        val opts = commonOpts ++ Map(DataSourceWriteOptions.RECORDKEY_FIELD_OPT_KEY -> "_row_key",
+          DataSourceWriteOptions.PARTITIONPATH_FIELD_OPT_KEY -> "partition_column",
+          DataSourceWriteOptions.KEYGENERATOR_CLASS_OPT_KEY -> classOf[SimpleKeyGenerator].getName,
+          HoodieBootstrapConfig.BOOTSTRAP_KEYGEN_CLASS -> classOf[SimpleKeyGenerator].getName,
+          DataSourceWriteOptions.TABLE_TYPE_OPT_KEY ->  DataSourceWriteOptions.COW_TABLE_TYPE_OPT_VAL,
+          DataSourceWriteOptions.PRECOMBINE_FIELD_OPT_KEY -> "_row_key",
+          KeyGeneratorOptions.HIVE_STYLE_PARTITIONING_OPT_KEY -> "true"
+        )
+        spark.sparkContext.hadoopConfiguration.set("parquet.avro.readInt96AsFixed", "true")
+        spark.sql("create table t1(_row_key int, a string, date_column date, timestamp_column timestamp, partition_column string) using parquet partitioned by (partition_column)")
+        spark.sql("insert into t1 partition(partition_column='p1') values" +
+          "(1,'b','2021-3-19','2021-3-19 14:24:30'),(2,'b','2021-3-19','2021-3-19 14:24:31')")
+        spark.sql("insert into t1 partition(partition_column='p2') values" +
+          "(3,'b','2021-3-19','2021-3-19 14:24:30'),(4,'b','2021-3-19','2021-3-19 14:24:31')")
+        spark.sql("drop table if exists t2")
+        spark.sql("create table t2(_row_key int, a string, date_column date, timestamp_column timestamp, partition_column string) using parquet partitioned by (partition_column)")
+        spark.sql("insert into t2 partition(partition_column='p1') values" +
+          // here only update one row for testing partially update a file
+          "(1,'b2','2021-3-19','2021-3-19 14:24:30')")
+        spark.sql("insert into t2 partition(partition_column='p2') values" +
+          "(3,'b2','2021-3-19','2021-3-19 14:24:30'),(4,'b2','2021-3-19','2021-3-19 14:24:31')")
+        val tb1 = TableIdentifier("t1", None)
+        val tb1Dir = new File(spark.sessionState.catalog.getTableMetadata(tb1).location)
+        spark.sql("select * from t1")
+          .write
+          .format("org.apache.hudi")
+          .options(opts)
+          .option(DataSourceWriteOptions.OPERATION_OPT_KEY, DataSourceWriteOptions.BOOTSTRAP_OPERATION_OPT_VAL)
+          .option(HoodieBootstrapConfig.BOOTSTRAP_BASE_PATH_PROP, tb1Dir.getAbsolutePath)
+          .mode(SaveMode.Append)
+          .save(basePath)
+
+        spark.sql("select * from t2")
+          .write
+          .format("org.apache.hudi")
+          .option(DataSourceWriteOptions.OPERATION_OPT_KEY, DataSourceWriteOptions.UPSERT_OPERATION_OPT_VAL)
+          .options(opts)
+          .mode(SaveMode.Append)
+          .save(basePath)
+
+        val hudiDf = spark.read.format("org.apache.hudi")
+          .options(opts)
+          .load(basePath + "/*")
+
+        assertResult(Seq[String]("2021-03-19 14:24:30", "2021-03-19 14:24:30",
+          "2021-03-19 14:24:31", "2021-03-19 14:24:31")
+          .map(row => Row(Timestamp.valueOf(row))).toArray)(hudiDf.select("timestamp_column")
+          .orderBy("timestamp_column").collect())
+      }
+    }
+
+  }
 }

