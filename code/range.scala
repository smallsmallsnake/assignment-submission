import org.apache.spark.{Partitioner, HashPartitioner, RangePartitioner}
import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.log4j.{Level, Logger}
import scala.util.Random
object RangePartitionerExperiment {

  case class ExpResult(dataset: String, strategy: String, duration: Double, records: Long)

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("ScalaPartitioner_RangeOnly")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    runWarmUp(spark)

    val hdfsBase = "hdfs://dase134:9000/experiment_random_parquet_500m"
    val totalRecords = "500000000"
    val numPartitions = 100

    val datasets = Map(
      "0_Uniform"    -> s"$hdfsBase/uniform_random_keys_100000_records_$totalRecords",
      "1_Zipf_0.3"   -> s"$hdfsBase/zipf_random_s_0.3_keys_100000_records_$totalRecords",
      "2_Zipf_0.5"   -> s"$hdfsBase/zipf_random_s_0.5_keys_100000_records_$totalRecords",
      "3_Zipf_0.7"   -> s"$hdfsBase/zipf_random_s_0.7_keys_100000_records_$totalRecords",
      "4_Zipf_1.0"   -> s"$hdfsBase/zipf_random_s_1.0_keys_100000_records_$totalRecords",
      "5_Zipf_1.5"   -> s"$hdfsBase/zipf_random_s_1.5_keys_100000_records_$totalRecords"
    )

    var results = scala.collection.mutable.ListBuffer[ExpResult]()

    println("\n===== Range Partition 实验 =====")

    for ((label, path) <- datasets.toSeq.sortBy(_._1)) {
      val df = spark.read.parquet(path)
      val rdd = df.rdd.map(r => (r.getLong(0), r.getInt(1)))

      rdd.cache()
      rdd.count()

      val res = runRange(spark, rdd, numPartitions, label)
      results += res

      rdd.unpersist()
    }

    printSummary(results.toList)
  }

  def runWarmUp(spark: SparkSession): Unit = {
    spark.range(2000000).repartition(40).groupBy("id").count().count()
  }

  def runRange(spark: SparkSession, rdd: RDD[(Long, Int)], partitions: Int, label: String): ExpResult = {
    print("  👉 Range 分区: Running... ")
    val start = System.nanoTime()

    val part = new RangePartitioner(partitions, rdd)
    val count = rdd.groupByKey(part).mapValues(_.sum).count()

    val duration = (System.nanoTime() - start) / 1e9
    println(f"完成: $duration%.2f s")
    ExpResult(label, "Range", duration, count)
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
RangePartitionerExperiment.main(Array())