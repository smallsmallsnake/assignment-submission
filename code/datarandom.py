import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, IntegerType
import numpy as np
import sys


def generate_dataset(distribution_type="zipf", skew_param=1.0, total_records=1_000_000_000,
                     num_keys=100_000, num_partitions=100, output_dir="./data",
                     output_format="parquet"):
    """
    生成不同分布类型的数据集
    """

    spark = SparkSession.builder \
        .appName(f"DataGenerator_{distribution_type}_{output_format}") \
        .config("spark.sql.adaptive.enabled", "false") \
        .getOrCreate()

    # --- 使用官方推荐方式设置日志等级 ---
    spark.sparkContext.setLogLevel("WARN")

    # 计算每个分区记录数
    records_per_partition = total_records // num_partitions
    if records_per_partition == 0:
        print("警告: 总记录数小于分区数，已将每分区记录数设为 1。")
        records_per_partition = 1

    def generate_data_partition(pdf_iter):
        """在 Executor 上并行执行的数据生成函数 (使用 pandas UDF)"""
        import pandas as pd
        import numpy as np

        for pdf in pdf_iter:
            if pdf.empty:
                continue

            dist_type = pdf['dist_type'].iloc[0]
            s = pdf['s'].iloc[0]
            num_keys = pdf['num_keys'].iloc[0]
            records_to_gen = pdf['records_to_gen'].iloc[0]

            # ----------- 分布逻辑 -----------
            if dist_type == "zipf" and s == 0:
                # 统一使用 Zipf(s=0) 模拟均匀分布 
                keys = np.random.choice(
                    np.arange(1, num_keys + 1),
                    size=records_to_gen,
                    replace=True
                )

            elif dist_type == "uniform":
                # 已弃用 —— 永远不会被调用（但保留避免报错）
                keys = np.random.choice(
                    np.arange(1, num_keys + 1),
                    size=records_to_gen,
                    replace=True
                )

            elif dist_type == "zipf":
                ranks = np.arange(1, num_keys + 1)
                probabilities = 1 / np.power(ranks, s)
                probabilities /= probabilities.sum()

                keys = np.random.choice(
                    ranks,
                    size=records_to_gen,
                    p=probabilities,
                    replace=True
                )
            else:
                raise ValueError(f"不支持的分布类型: {dist_type}")

            values = np.random.randint(1, 1001, size=records_to_gen)

            yield pd.DataFrame({
                "key": keys.astype(np.int64),
                "value": values.astype(np.int32)
            })

    # Schema定义
    output_schema = StructType([
        StructField("key", LongType(), False),
        StructField("value", IntegerType(), False)
    ])

    # 驱动生成元信息
    driver_data = [
        (distribution_type, skew_param, num_keys, records_per_partition)
        for _ in range(num_partitions)
    ]

    driver_df = spark.createDataFrame(
        driver_data,
        ["dist_type", "s", "num_keys", "records_to_gen"]
    ).repartition(num_partitions)

    print(f"Generating {total_records} records with {distribution_type} distribution in {output_format.upper()} format...")
    result_df = driver_df.mapInPandas(generate_data_partition, schema=output_schema)

    print("Data distribution summary (Top 10 keys):")
    stats_df = result_df.groupBy("key").count()
    total_count = stats_df.agg(F.sum("count")).collect()[0][0]
    stats_df.orderBy(F.desc("count")).show(10)

    top_10_pct_count = stats_df.orderBy(F.desc("count")) \
        .limit(int(num_keys * 0.1)) \
        .agg(F.sum("count")).collect()[0][0]

    skew_ratio = top_10_pct_count / total_count if total_count > 0 else 0
    print(f"Top 10% keys contain {skew_ratio:.2%} of total data")

 # ------------------ 命名规则修改 ------------------

    if distribution_type == "uniform" or (distribution_type == "zipf" and skew_param == 0):
        path_name = f"uniform_random_keys_{num_keys}_records_{total_records}"
    else:
        path_name = f"zipf_random_s_{skew_param}_keys_{num_keys}_records_{total_records}"

    output_path = f"{output_dir}/{path_name}"

    print(f"Saving data to {output_path} ...")

    if output_format == "parquet":
        result_df.write.mode("overwrite").parquet(output_path)
    elif output_format == "csv":
        result_df.write.mode("overwrite").csv(output_path, header=True)
    elif output_format == "json":
        result_df.write.mode("overwrite").json(output_path)
    else:
        print(f"不支持的输出格式: {output_format}，将使用 CSV 代替。")
        result_df.write.mode("overwrite").csv(output_path, header=True)

    print(f"Data successfully saved to {output_path}")
    spark.stop()
    return output_path, skew_ratio


def generate_experiment_datasets():
    """生成多个规模 × 多种分布 的全量数据集"""

    HDFS_PATH = "hdfs://dase134:9000"

    size_configs = {

        "500m":500_000_000
    }


    skew_levels = [0.3, 0.5, 0.7, 1.0, 1.5]

    all_datasets = {}

    for size_name, total_records in size_configs.items():

        print("\n" + "=" * 80)
        print(f"开始生成规模 = {size_name} ({total_records:,} 条记录) 的所有数据集")
        print("=" * 80)

        output_dir = f"{HDFS_PATH}/experiment_random_parquet_{size_name}"

        base_params = {
            "total_records": total_records,
            "num_keys": 100_000,
            "num_partitions": 400,
            "output_dir": output_dir,
            "output_format": "parquet"
        }

        all_datasets[size_name] = {}

        # ---------------- Uniform（其实是 Zipf(s=0)） ----------------
        print("-" * 50)
        print(f"[{size_name}] 生成 Uniform 数据集 (使用 Zipf(s=0) 替代)")
        print("-" * 50)

        uniform_path, uniform_skew = generate_dataset(
            distribution_type="zipf",    # 用 zipf 替代 uniform
            skew_param=0,                 # s=0
            **base_params
        )

        all_datasets[size_name]["uniform"] = {
            "path": uniform_path,
            "skew_ratio": uniform_skew
        }

        # ---------------- Zipf 各种 s ----------------
        for skew in skew_levels:
            print("-" * 50)
            print(f"[{size_name}] 生成 Zipf 数据集 (s={skew})")
            print("-" * 50)

            zipf_params = base_params.copy()
            zipf_params["skew_param"] = skew

            zipf_path, zipf_skew = generate_dataset(
                distribution_type="zipf",
                **zipf_params
            )

            all_datasets[size_name][f"zipf_s_{skew}"] = {
                "path": zipf_path,
                "skew_ratio": zipf_skew
            }

    # ---------------- Summary ----------------
    print("\n" + "=" * 100)
    print("全部数据生成完毕！以下是路径与倾斜度统计：")
    print("=" * 100)

    for size_name, datasets in all_datasets.items():
        print(f"\n### 数据规模：{size_name}")
        for name, info in datasets.items():
            print(f"- {name}: 路径={info['path']}, 倾斜度={info['skew_ratio']:.2%}")

    return all_datasets


def test_small_dataset():
    """生成小数据集用于测试"""

    HDFS_TEST_PATH = "hdfs://dase134:9000/test_random_parquet"

    test_path, test_skew = generate_dataset(
        distribution_type="zipf",
        skew_param=1.0,
        total_records=100_000,
        num_keys=1_000,
        num_partitions=10,
        output_dir=HDFS_TEST_PATH,
        output_format="parquet"
    )
    print(f"测试数据生成完成: {test_path}, 倾斜度: {test_skew:.2%}")


if __name__ == "__main__":

    print("生成完整实验数据集...")
    datasets = generate_experiment_datasets()