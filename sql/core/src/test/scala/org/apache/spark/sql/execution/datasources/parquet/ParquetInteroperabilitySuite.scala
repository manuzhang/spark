/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.datasources.parquet

import java.io.File
import java.time.ZoneOffset

import org.apache.hadoop.fs.Path
import org.apache.parquet.column.statistics.BinaryStatistics
import org.apache.parquet.schema.ColumnOrder
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, StructField, StructType}
import org.apache.spark.util.Utils

class ParquetInteroperabilitySuite extends ParquetCompatibilityTest with SharedSparkSession {
  test("parquet files with different physical schemas but share the same logical schema") {
    import ParquetCompatibilityTest._

    // This test case writes two Parquet files, both representing the following Catalyst schema
    //
    //   StructType(
    //     StructField(
    //       "f",
    //       ArrayType(IntegerType, containsNull = false),
    //       nullable = false))
    //
    // The first Parquet file comes with parquet-avro style 2-level LIST-annotated group, while the
    // other one comes with parquet-protobuf style 1-level unannotated primitive field.
    withTempDir { dir =>
      val avroStylePath = new File(dir, "avro-style").getCanonicalPath
      val protobufStylePath = new File(dir, "protobuf-style").getCanonicalPath

      val avroStyleSchema =
        """message avro_style {
          |  required group f (LIST) {
          |    repeated int32 array;
          |  }
          |}
        """.stripMargin

      writeDirect(avroStylePath, avroStyleSchema, { rc =>
        rc.message {
          rc.field("f", 0) {
            rc.group {
              rc.field("array", 0) {
                rc.addInteger(0)
                rc.addInteger(1)
              }
            }
          }
        }
      })

      logParquetSchema(avroStylePath)

      val protobufStyleSchema =
        """message protobuf_style {
          |  repeated int32 f;
          |}
        """.stripMargin

      writeDirect(protobufStylePath, protobufStyleSchema, { rc =>
        rc.message {
          rc.field("f", 0) {
            rc.addInteger(2)
            rc.addInteger(3)
          }
        }
      })

      logParquetSchema(protobufStylePath)

      checkAnswer(
        spark.read.parquet(dir.getCanonicalPath),
        Seq(
          Row(Seq(0, 1)),
          Row(Seq(2, 3))))
    }
  }

  test("SPARK-36803: parquet files with legacy mode and schema evolution") {
    // This test case writes arrays in Parquet legacy mode and schema evolution and verifies that
    // the data can be correctly read back.

    Seq(false, true).foreach { legacyMode =>
      Seq(false, true).foreach { offheapEnabled =>
        withSQLConf(
            SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacyMode.toString,
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString) {
          withTempPath { tableDir =>
            val schema1 = StructType(
              StructField("col-0", ArrayType(
                StructType(
                  StructField("col-0", IntegerType, true) ::
                  Nil
                ),
                containsNull = false // allows to create 2-level Parquet LIST type in legacy mode
              )) ::
              Nil
            )
            val row1 = Row(Seq(Row(1)))
            val df1 = spark.createDataFrame(spark.sparkContext.parallelize(row1 :: Nil, 1), schema1)
            df1.write.parquet(tableDir.getAbsolutePath)

            val schema2 = StructType(
              StructField("col-0", ArrayType(
                StructType(
                  StructField("col-0", IntegerType, true) ::
                  StructField("col-1", IntegerType, true) :: // additional field
                  Nil
                ),
                containsNull = false
              )) ::
              Nil
            )
            val row2 = Row(Seq(Row(1, 2)))
            val df2 = spark.createDataFrame(spark.sparkContext.parallelize(row2 :: Nil, 1), schema2)
            df2.write.mode("append").parquet(tableDir.getAbsolutePath)

            // Reading of data should succeed and should not fail with
            // java.lang.ClassCastException: optional int32 col-0 is not a group
            withAllParquetReaders {
              checkAnswer(
                spark.read.schema(schema2).parquet(tableDir.getAbsolutePath),
                Seq(
                  Row(Seq(Row(1, null))),
                  Row(Seq(Row(1, 2)))
                )
              )
            }
          }
        }
      }
    }
  }

  test("SPARK-63012: reject a LIST-annotated group without exactly one repeated field") {
    import ParquetCompatibilityTest._

    withTempPath { dir =>
      val path = dir.getCanonicalPath
      // The only field of `a` is not repeated, and `b` has two fields.
      val schema =
        """message root {
          |  optional group a (LIST) {
          |    required int32 array;
          |  }
          |  optional group b (LIST) {
          |    repeated int32 array;
          |    repeated int32 array2;
          |  }
          |}
        """.stripMargin

      writeDirect(path, schema, { rc =>
        rc.message {
          rc.field("a", 0) {
            rc.group {
              rc.field("array", 0) {
                rc.addInteger(1)
                rc.addInteger(2)
              }
            }
          }
        }
      }, { rc =>
        rc.message {
          rc.field("a", 0) {
            rc.group {
              rc.field("array", 0) {
                rc.addInteger(3)
              }
            }
          }
        }
      })

      val parquetSchema = readParquetSchema(path).asGroupType()
      Seq("a", "b").foreach { name =>
        withAllParquetReaders {
          val e = intercept[SparkException] {
            spark.read.schema(s"$name ARRAY<INT>").parquet(path).collect()
          }
          checkError(
            exception = e.getCause.asInstanceOf[AnalysisException],
            condition = "_LEGACY_ERROR_TEMP_3071",
            parameters = Map("msg" -> s"Invalid list type ${parquetSchema.getType(name)}"))
        }
      }
    }
  }

  test("parquet timestamp conversion") {
    // Make a table with one parquet file written by impala, and one parquet file written by spark.
    // We should only adjust the timestamps in the impala file, and only if the conf is set
    val impalaFile = "test-data/impala_timestamp.parq"

    // here are the timestamps in the impala file, as they were saved by impala
    val impalaFileData =
      Seq(
        "2001-01-01 01:01:01",
        "2002-02-02 02:02:02",
        "2003-03-03 03:03:03"
      ).map(java.sql.Timestamp.valueOf)
    val impalaPath = Thread.currentThread().getContextClassLoader.getResource(impalaFile)
      .toURI.getPath
    withTempPath { tableDir =>
      val ts = Seq(
        "2004-04-04 04:04:04",
        "2005-05-05 05:05:05",
        "2006-06-06 06:06:06"
      ).map { s => java.sql.Timestamp.valueOf(s) }
      import testImplicits._
      // match the column names of the file from impala
      val df = spark.createDataset(ts).toDF().repartition(1).withColumnRenamed("value", "ts")
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key ->
          SQLConf.ParquetOutputTimestampType.INT96.toString) {
        df.write.parquet(tableDir.getAbsolutePath)
      }
      val impalaPart = new File(tableDir, "part-00001.parq")
      Utils.copyFile(new File(impalaPath), impalaPart)

      // Only the Spark file declares chronological INT96 order. The legacy Impala file
      // has no defined order, so its bounds cannot be used for filtering.
      val footers = readAllFootersWithoutSummaryFiles(
        new Path(tableDir.toURI), spark.sessionState.newHadoopConf())
      assert(footers.size == 2)
      footers.foreach { footer =>
        val metadata = footer.getParquetMetadata
        assert(metadata.getFileMetaData.getSchema.getColumns.size == 1)
        val column = metadata.getBlocks.get(0).getColumns.get(0)
        assert(column.getPrimitiveType.getPrimitiveTypeName == PrimitiveTypeName.INT96)
        val stats = column.getStatistics.asInstanceOf[BinaryStatistics]
        if (footer.getFile.getName == impalaPart.getName) {
          assert(column.getPrimitiveType.columnOrder() == ColumnOrder.undefined())
          assert(!stats.hasNonNullValue)
        } else {
          assert(column.getPrimitiveType.columnOrder() == ColumnOrder.int96TimestampOrder())
          assert(stats.hasNonNullValue)
          val micros = ts.map(DateTimeUtils.fromJavaTimestamp(_))
          assert(ParquetRowConverter.binaryToSQLTimestamp(stats.genericGetMin()) == micros.min)
          assert(ParquetRowConverter.binaryToSQLTimestamp(stats.genericGetMax()) == micros.max)
        }
      }

      Seq(false, true).foreach { int96TimestampConversion =>
        withAllParquetReaders {
          withSQLConf(
              SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION.key -> int96TimestampConversion.toString) {
            val readBack = spark.read.parquet(tableDir.getAbsolutePath).collect()
            assert(readBack.length === 6)
            // if we apply the conversion, we'll get the "right" values, as saved by impala in the
            // original file.  Otherwise, they're off by the local timezone offset, set to
            // America/Los_Angeles in tests
            val impalaExpectations = if (int96TimestampConversion) {
              impalaFileData
            } else {
              impalaFileData.map { ts =>
                DateTimeUtils.toJavaTimestamp(DateTimeUtils.convertTz(
                  DateTimeUtils.fromJavaTimestamp(ts),
                  ZoneOffset.UTC,
                  DateTimeUtils.getZoneId(conf.sessionLocalTimeZone)))
              }
            }
            val fullExpectations = (ts ++ impalaExpectations).map(_.toString).sorted.toArray
            val actual = readBack.map(_.getTimestamp(0).toString).sorted
            withClue(
              s"int96TimestampConversion = $int96TimestampConversion; " +
              s"vectorized = ${SQLConf.get.parquetVectorizedReaderEnabled}") {
              assert(fullExpectations === actual)

              // These queries should return the entire dataset with the conversion applied,
              // but if the predicates were applied to the raw values in parquet, they would
              // incorrectly filter data out.
              val query = spark.read.parquet(tableDir.getAbsolutePath)
                .where("ts > '2001-01-01 01:00:00'")
              val countWithFilter = query.count()
              val exp = if (int96TimestampConversion) 6 else 5
              assert(countWithFilter === exp, query)
            }
          }
        }
      }
    }
  }
}
