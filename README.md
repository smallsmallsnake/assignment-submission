## 研究目的

探究不同分区策略对Spark DAG调度与任务执行的影响

## 研究内容

深入理解Spark的DAG调度器，分析分区器(Partitioner)对 Stage 划分的影响。分析HashPartitioner、RangePartitioner以及自定义Partitioner的优缺点及适用场景。在不同的key分布(均匀分布与数据倾斜)下，研究如何通过调整分区策略来提升作业性能。

## 实验

### 实验环境

* 硬件：

  节点数 ：3 节点（1 主 2 从，Master + 2 Worker）

  CPU 核数 ：master 4 个，每个 worker 节点 32 个，集群总核数 68

  内存大小 ：master 8GiB，每个 worker 节点 64.0 GiB，集群总内存 136.0 GiB

  网络带宽 ：1000 Mbps

  存储类型 ：全集群均为 SSD

* 软件：

  操作系统 ：Ubuntu 24.04.2 LTS

  JDK 版本 ：OpenJDK 1.8.0_371

  Spark版本 ：Apache Spark 3.5.7

  Python版本 ：3.9.16

  hdfs版本：Hadoop 3.3.5

  spark配置：master+worker（32+64）*2（见图）

![image-20251118200531062](./assets/image-20251118200531062-1764939769837-1.png)

#### 集群配置

spark-env.sh

![1763881991546](./assets/1763881991546.png)

spark-defaults.conf 

![image-20251118200809017](./assets/image-20251118200809017.png)

HDFS配置：http://49.52.27.134:9870 （二节点分布式存储）

![image-20251204100937820](./assets/image-20251204100937820.png)

![image-20251204100957314](./assets/image-20251204100957314.png)

### 实验负载

为了数据规模以及倾斜度的可控性，以及方便控制变量。该数据集由**Spark脚本**生成。数据由**均匀分布**和**Zipfian分布**构成。

**数据格式：**  parquet格式

**数据结构：** （key,value)

- `key`: **LongType** (长整型，Key的范围是 1 到 100,000)
- `value`: **IntegerType** (整型，1-1000之间的整数)

| **数据集名称** | **倾斜度 (s 值)** | **Top 10% Keys 占比 (大约)** | **实验目的** |
| -------------- | ----------------- | ---------------------------- | ------------ |
| `uniform`      | 0 (均匀)          | 10%                          | **基准测试** |
| `zipf_s_0.3`   | 0.3               | 20%                          | **轻度倾斜** |
| `zipf_s_0.5`   | 0.5               | 30%                          | **轻度倾斜** |
| `zipf_s_0.7`   | 0.7               | 50%                          | **中度倾斜** |
| `zipf_s_1.0`   | 1.0               | 80%                          | **重度倾斜** |
| `zipf_s_1.5`   | 1.5               | 99%                          | **极端倾斜** |

**数据集生成代码：**datarandom.py

**数据集大小：**10million、500million不同规模（10m测试 500m实验）



实验使用**聚合转换函数** 

    shuffled_rdd = pair_rdd.groupByKey(numPartitions=num_partitions)
    
    result_rdd = shuffled_rdd.mapValues(lambda values: sum(values))
    
    count = result_rdd.count()

### 实验步骤

#### HashPartitioner	

**关键代码**：（spark默认使用HashPartitioner，无显示调用，故不展示关键代码）

![image-20251205214034766](./assets/image-20251205214034766.png)

![image-20251205214053178](./assets/image-20251205214053178.png)

![image-20251205214140969](./assets/image-20251205214140969.png)

#### RangePartitioner

**关键代码**：

case "Range" => new RangePartitioner(partitions, rdd)

![image-20251205214237493](./assets/image-20251205214237493.png)

![image-20251205214252059](./assets/image-20251205214252059.png)

![image-20251205214306326](./assets/image-20251205214306326.png)

#### 自定义Partitioner1

**关键代码**：

```scala
def runCustom(spark: SparkSession, rdd: RDD[(Long, Int)], parts: Int, label: String): ExpResult = {
    print("  👉 Custom 分区: Running... ")
    val start = System.nanoTime()

    val part = new new Partitioner {
          override def numPartitions: Int = partitions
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
  }
    val count = rdd.groupByKey(part).mapValues(_.sum).count()

    val duration = (System.nanoTime() - start) / 1e9
    println(f"完成: $duration%.2f s")
    ExpResult(label, "Custom", duration, count)
  }

```

![image-20251205214418613](./assets/image-20251205214418613.png)

![image-20251205214338329](./assets/image-20251205214338329.png)

![image-20251205214353064](./assets/image-20251205214353064.png)

#### 自定义Partitioner2

**关键代码**

```scala
val sampleMap = rdd.map(_._1).sample(false, 0.001, seed=42).countByValue()
val hotKeys = sampleMap.toSeq.sortBy(-_._2).take(10).map(_._1).toSet
val bcHotKeys = spark.sparkContext.broadcast(hotKeys)

if (bcHotKeys.value.contains(k)) {
  ((k, Random.nextInt(saltFactor)), v) // 热点打散
} else {
  ((k, 0), v) // 普通保留
}

// 局部聚合
val localResult = processedRdd
  .groupByKey(new HashPartitioner(parts))
  .mapValues(_.sum)

// 全局聚合
val finalCount = localResult
  .map { case ((k, _), partialSum) => (k, partialSum) }
  .groupByKey(new HashPartitioner(parts))
  .count()

```

##### ![image-20251205214508283](./assets/image-20251205214508283.png)

![image-20251205214522750](./assets/image-20251205214522750.png)

![image-20251205214537204](./assets/image-20251205214537204.png)

### 实验结果与分析

#### HashPartitioner	

![拼图hash](./assets/拼图hash.png)

**结论**

Hash 分区器在数据分布均匀时表现良好，各 Reduce Task 的执行时间较为均衡，资源利用率高。然而，随着数据倾斜程度加剧，其性能迅速恶化：高频 key 被哈希到少数分区，导致这些任务处理的数据量急剧增加，形成严重的“长尾效应”和单点瓶颈。随着倾斜度上升，部分任务耗时飙升至数十万毫秒，而多数任务则几乎空闲，系统整体效率被拖累。

极端倾斜场景下（如 Zipf_1.5），慢任务的延迟主要由**纯计算时间**主导，说明瓶颈在于数据聚合本身的计算开销。尽管总 Shuffle 读取量随倾斜度增加而减少（因数据集中），但最大 Reduce 时间却呈指数级增长，反映出负载不均对作业完成时间的决定性影响。箱线图清晰揭示了任务间差异的扩大：在均匀数据中，任务耗时和 Shuffle 读取量分布集中；而在重度倾斜下，极值点显著突出，说明 Hash 分区器无法有效缓解数据倾斜问题。因此，Hash 分区器虽简单高效，但在真实世界中常见非均匀数据场景下存在明显缺陷，需结合加盐、Range 分区或自适应优化策略以提升性能。

#### RangePartitioner

![WPS拼图0range](./assets/WPS拼图0range.png)

随着数据倾斜程度的加大，Shuffle物理数据量呈现出明显的下降趋势，这主要是因为高倾斜数据具有极高的重复度，使得 Shuffle 阶段的序列化与压缩效率显著提升，从而大幅节省了网络与磁盘 IO 开销；同时，各场景下均未发生磁盘溢写，说明当前内存资源足以支撑数据处理。

随着数据倾斜程度的加剧，Spark 作业的整体性能呈现显著恶化趋势，Application Duration 从均匀分布下的 4.2 分钟延长至 6.4 分钟，且平均 Task 耗时也翻倍上升，这直观地证实了Straggler 问题是导致性能下降的核心原因——即少数处理“热点 Key”的任务严重拖慢了整个作业的进度；与此同时，极度倾斜下的平均 GC 时间反而降至最低（37.0 ms），这侧面说明此时大部分分配到少量数据的 Task 几乎没有内存压力，从而拉低了全局 GC 均值，进一步佐证了性能瓶颈在于个别长尾任务的计算等待，而非全局的内存资源紧张。

#### 自定义Partitioner1

![image-20251205205038195](./assets/image-20251205205038195.png)

**结论**
在 均匀数据（Uniform) 下性能与 HashPartitioner 基本一致，但随着 Zipf 倾斜系数从 0.3 → 1.5 增强，Custom 分区器的性能快速恶化；图中可以看到 reduce task 的执行时间呈明显“长尾”，Shuffle Read Bytes 分布极度不均，部分分区承载的数据量比其他分区高出数十倍，导致最慢任务的运行时间在 Zipf 1.0–1.5 下显著拉高，并成为整个 Stage 的瓶颈。虽然没有出现内存或磁盘 spill，但 reduce hotspot 导致的计算时间、Shuffle Read 时间急剧上升，使其在所有策略中对倾斜最不鲁棒，尤其在 Zipf 1.5 下表现最差；相比之下，Salted 和 Range 分区策略在重倾斜场景下明显更均衡更高效。因此，Custom 分区器总体上 只适用于键分布均匀的数据集，对 Zipf 等重倾斜分布完全不合适。

#### 自定义Partitioner2

![cus2](./assets/cus2.jpg)

图1、图2把该分区策略涉及到的所有任务画在了二维图上，从图中可以看出分区策略能够很好的实现**负载均衡**，图1的横轴是100个分区，纵轴是分区对应任务的处理时长，随着数据集倾斜度的增加，分区器之间的处理时间分布很均匀，没有出现长尾效应，图2的横轴是shuffle的数据量，纵轴为任务处理时间，随着数据集倾斜度的增加，任务的处理时间和shuffle数据量呈线性关系，说明该分区策略能够很好的对高倾斜度的数据进行有效划分分区。

图5、图6对所有任务的计算时间和shuffle数据量进行的统计，可以看出，任务的总处理时间和shuffle数据量、节点的计算时间、GC时间都有很高的相关性。从占比上看，在本策略下，任务总处理时间主要依赖于shuffle数据量，得益于负载均衡，本策略能够将个别热点任务的计算压力分摊到多个任务中，极大减少了个别节点的超长计算时间，从而降低当前阶段的总计算时间，相较于默认策略，平均时长从100s+降低1个数量级到了10s+。从数据集的横向比较上来看，不同数据集的处理时长波动不大，能够很好的处理不同倾斜度下的数据集，Zipf 1.0 时性能最差，可能是因为在这个倾斜度下，热点 Key 还没有“集中”到仅靠 Top-k就能覆盖的程度（导致大量未被加盐的次热点 Key 造成倾斜）。

图7、图8展示了处理时间和Shuffle数据量的箱线图，可以看到不管是处理时间还是Shuffle的数据量的箱形都会相对较宽，而且离群点都不是很远，说明分区策略确实有效。

- **优点**：
  - **针对性强**：只对 Top-k 热点 Key 进行加盐打散，极大减少了不需要打散的 Key (长尾数据) 的 Shuffle 开销和处理复杂度。
  - **解决单点瓶颈**：通过加盐操作将热点任务的计算压力分摊到了多个 Task 中。
  - **自动化**：通过采样自动发现热点，不需要人工指定哪些 Key 是热点。
- **缺点**：
  - **采样开销与偏差**：需要额外的 Job 进行采样。如果数据量巨大且采样率太低，可能漏掉真正的热点；如果采样率太高，Driver 端可能会 OOM 或耗时过长。
  - **两次 Shuffle**：虽然只针对部分数据，但整体流程依然经历了两次 Shuffle (一次局部聚合，一次全局聚合)，对于非倾斜数据，比默认hash要慢。



### 结论



![trend_1_duration](./assets/trend_1_duration.png)

![trend_3_gc](./assets/trend_3_gc.png)

![trend_2_shuffle](./assets/trend_2_shuffle.png)

![compare_zipf1.5_shuffle_boxplot_log_clean](./assets/compare_zipf1.5_shuffle_boxplot_log_clean.png)

现象：

- 在 低倾斜度 (0_Uniform ~ 1_Zipf_0.3) 时，`Hash`  和 `Range`  表现最好，耗时极低。
- 在 高倾斜度 (4_Zipf_1.0 ~ 5_Zipf_1.5) 时，`Hash`、`Range` 和 `Custom1` 的耗时呈指数级爆炸。`Custom1`  在 Zipf 1.5 时甚至达到了 250秒以上。
- Custom2 表现极其稳定。虽然在低倾斜场景下略慢（因为有采样和两次 Shuffle 的开销），但在 Zipf 1.5 的极端倾斜下，它仅需约 10秒，而其他策略需要 200多秒。
- 在zipf1.5数据集的shuffle数据量的箱线图中，Hash/Range/Custom1的箱体极扁，有极端的离群点（对数坐标下），Custom2的箱体较高且大，且没有太远的离群点。
- Custom2 的 Shuffle 数据量始终是最高的，远高于其他策略。

原因：

1. `Hash`/`Range`/`Custom1` 在数据均匀时最快，。

- `Hash`/`Range`/`Custom1` 在高倾斜时因单点瓶颈而性能崩溃，受困于长尾效应。极少数 Key 占据了绝大部分数据。这些 Key 被分发到同一个 Executor，导致该 Executor 处理时间极长，拖慢了整个任务。
- `Custom2` 通过加盐 将热点 Key 炸散到了多个分区并行处理，将大任务拆解分散，消除了单点瓶颈。
- Custom2 做了两次 Shuffle，而其他策略只有一次Shuffle。Custom2先进行了 `groupByKey` (加盐后的第一次 Shuffle)，然后去盐后又做了一次 `groupByKey` (第二次 Shuffle)。这牺牲了网络传输量来换取负载均衡。



### 分工

**贡献度：**林杨25% 张钰婷25% 江倩倩25% 杨尚辉25%

1.环境搭建（林杨）
2.技术调研（张钰婷 江倩倩）
3.指标搭建 （林杨 张钰婷）
4.4个分区+数据收集（林杨 张钰婷 江倩倩 杨尚辉）
5.ppt+演讲内容（林杨 张钰婷 江倩倩 杨尚辉）
6.视频（杨尚辉）