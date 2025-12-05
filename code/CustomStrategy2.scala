import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.spark.HashPartitioner
import org.apache.log4j.{Level, Logger}
import scala.util.Random

object CustomStrategy2 {

  case class ExpResult(dataset: String, strategy: String, duration: Double, records: Long)

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder
      .appName("Scala_Custom2_Hybrid")
      .config("spark.sql.adaptive.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    Logger.getLogger("org").setLevel(Level.WARN)

    import spark.implicits._
    runWarmUp(spark)

    val hdfsBase = "hdfs://dase134:9000/experiment_random_parquet_500m"
    val totalRecords = "500000000"
    val numPartitions = 100
    val saltFactor = 50

    // 针对高倾斜场景测试
    // val datasets = Map(
    //   "0_Uniform"    -> s"$hdfsBase/uniform_random_keys_100000_records_$totalRecords",
    //   "5_Zipf_1.5"   -> s"$hdfsBase/zipf_random_s_1.5_keys_100000_records_$totalRecords"
    // )
    
    val datasets = Map(
      "0_Uniform"    -> s"$hdfsBase/uniform_random_keys_100000_records_$totalRecords",
      "1_Zipf_0.3"   -> s"$hdfsBase/zipf_random_s_0.3_keys_100000_records_$totalRecords",
      "2_Zipf_0.5"   -> s"$hdfsBase/zipf_random_s_0.5_keys_100000_records_$totalRecords",
      "3_Zipf_0.7"   -> s"$hdfsBase/zipf_random_s_0.7_keys_100000_records_$totalRecords",
      "4_Zipf_1.0"   -> s"$hdfsBase/zipf_random_s_1.0_keys_100000_records_$totalRecords",
      "5_Zipf_1.5"   -> s"$hdfsBase/zipf_random_s_1.5_keys_100000_records_$totalRecords"
    )

    var results = scala.collection.mutable.ListBuffer[ExpResult]()

    println("\n=========================================================")
    println(s"🚀 Custom2: 采样隔离策略 (Hybrid / Isolation)")
    println("=========================================================")

    for ((label, path) <- datasets.toSeq.sortBy(_._1)) {
      println(s"\n📂 数据集: $label")
      try {
        val df = spark.read.parquet(path)
        val rdd = df.rdd.map(r => (r.getLong(0), r.getInt(1)))
        
        rdd.cache()
        rdd.count()

        val res = runHybridStrategy(spark, rdd, numPartitions, saltFactor, label)
        results += res

        rdd.unpersist()
      } catch {
        case e: Exception => println(s"❌ 错误: ${e.getMessage}")
      }
    }
    printSummary(results.toList)
  }

  def runWarmUp(spark: SparkSession): Unit = {
    println("🔥 系统预热中...")
    spark.range(2000000).repartition(40).groupBy("id").count().count()
  }

  def runHybridStrategy(spark: SparkSession, rdd: RDD[(Long, Int)], parts: Int, saltFactor: Int, label: String): ExpResult = {
    print("  👉 [Step 1] 采样探测热点 Key... ")
    val start = System.nanoTime()

    // 1. 采样 (Sample): 取 0.1% 数据，计算频率最高的 Top 10 Key
    // 注意：countByValue 会将结果拉回 Driver，仅适用于采样后数据量较小的情况
    val sampleMap = rdd.map(_._1).sample(false, 0.001, seed=42).countByValue()
    val hotKeys = sampleMap.toSeq.sortBy(-_._2).take(10).map(_._1).toSet

    println(s"发现热点 Key: ${hotKeys.mkString(", ")}")

    // 2. 广播 (Broadcast) 热点 Key 列表
    val bcHotKeys = spark.sparkContext.broadcast(hotKeys)

    print("  👉 [Step 2] 执行混合分区聚合... ")
    
    // 3. 混合加盐 (Hybrid Salting)
    // 如果是热点 Key -> 变成 ((Key, Random), Value)
    // 如果是普通 Key -> 变成 ((Key, 0), Value)  <-- 注意这里用 0 占位，保持类型一致
    val processedRdd = rdd.map { case (k, v) =>
      if (bcHotKeys.value.contains(k)) {
        ((k, Random.nextInt(saltFactor)), v)
      } else {
        ((k, 0), v)
      }
    }

    // 4. 局部聚合
    val localResult = processedRdd
      .groupByKey(new HashPartitioner(parts))
      .mapValues(_.sum)

    // 5. 去盐并全局聚合
    val finalCount = localResult
      .map { case ((k, _), partialSum) => (k, partialSum) }
      .reduceByKey(new HashPartitioner(parts), _ + _)
      .count()

    val duration = (System.nanoTime() - start) / 1e9
    println(f"完成: $duration%.2f s")
    
    ExpResult(label, "Hybrid", duration, finalCount)
  }

  def printSummary(results: List[ExpResult]): Unit = {
    println("\n" + "=" * 90)
    println(s"📊 Custom2 (Hybrid) 实验结果汇总")
    println("=" * 90)
    results.foreach { r =>
      println(f"| ${r.dataset}%-20s | ${r.duration}%-12.2f | ${r.records}%-12d |")
    }
    println("=" * 90)
  }
}
CustomStrategy2.main(Array())