import org.apache.spark.{Partitioner, HashPartitioner, RangePartitioner}
import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.log4j.{Level, Logger}
import scala.util.Random

object CustomPartitionerExperiment {

  case class ExpResult(dataset: String, strategy: String, duration: Double, records: Long)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder
      .appName("ScalaPartitioner_CustomOnly")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    runWarmUp(spark)

    val hdfsBase = "hdfs://dase134:9000/experiment_random_parquet_100m"
    val totalRecords = "100000000"
    val parts = 100  // 使用 parts 作为变量名

    val datasets = Map(
      "0_Uniform"    -> s"$hdfsBase/uniform_random_keys_100000_records_$totalRecords",
      "1_Zipf_0.3"   -> s"$hdfsBase/zipf_random_s_0.3_keys_100000_records_$totalRecords",
      "2_Zipf_0.5"   -> s"$hdfsBase/zipf_random_s_0.5_keys_100000_records_$totalRecords",
      "3_Zipf_0.7"   -> s"$hdfsBase/zipf_random_s_0.7_keys_100000_records_$totalRecords",
      "4_Zipf_1.0"   -> s"$hdfsBase/zipf_random_s_1.0_keys_100000_records_$totalRecords",
      "5_Zipf_1.5"   -> s"$hdfsBase/zipf_random_s_1.5_keys_100000_records_$totalRecords"
    )

    var results = scala.collection.mutable.ListBuffer[ExpResult]()

    println("\n===== Custom Partition 实验 =====")

    for ((label, path) <- datasets.toSeq.sortBy(_._1)) {
      val df = spark.read.parquet(path)
      val rdd = df.rdd.map(r => (r.getLong(0), r.getInt(1)))

      rdd.cache()
      rdd.count()

      val res = runCustom(spark, rdd, parts, label)  // 传递 parts 参数
      results += res

      rdd.unpersist()
    }

    printSummary(results.toList)

    spark.stop()
  }

  def runWarmUp(spark: SparkSession): Unit = {
    spark.range(2000000).repartition(40).groupBy("id").count().count()
  }

  def runCustom(spark: SparkSession, rdd: RDD[(Long, Int)], parts: Int, label: String): ExpResult = {
    print("  👉 Custom 分区: Running... ")
    val start = System.nanoTime()

    val part = new Partitioner {  // 修复：去掉重复的 new
      override def numPartitions: Int = parts  // 使用 parts
      override def getPartition(key: Any): Int = {
        val k = key.asInstanceOf[Long]
        val mod = k % numPartitions
        if (mod < 0) (mod + numPartitions).toInt else mod.toInt
      }
      override def equals(other: Any): Boolean = other match {
        case h: Partitioner => h.numPartitions == numPartitions
        case _ => false
      }
    }

    val count = rdd.groupByKey(part).mapValues(_.sum).count()

    val duration = (System.nanoTime() - start) / 1e9
    println(f"完成: $duration%.2f s")
    ExpResult(label, "Custom", duration, count)
  }

  def printSummary(results: List[ExpResult]): Unit = {
    println("\n" + "=" * 90)
    println(s"📊 ${results.head.strategy} 分区器实验结果汇总")
    println("=" * 90)

    println(f"| ${"数据集"}%-20s | ${"耗时(s)"}%-12s | ${"记录数"}%-12s |")
    println(f"|${"-"*22}|${"-"*14}|${"-"*14}|")

    results.foreach { r =>
      println(f"| ${r.dataset}%-20s | ${r.duration}%-12.2f | ${r.records}%-12d |")
    }

    println("=" * 90)
  }
}