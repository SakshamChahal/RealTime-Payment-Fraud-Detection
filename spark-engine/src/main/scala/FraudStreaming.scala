
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import com.datastax.oss.driver.api.core.CqlSession
import java.net.InetSocketAddress

object FraudStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Real-Time Payment Fraud Detection")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("Starting Real-Time Payment Fraud Detection...")

    // 1. Transaction JSON schema
    val transactionSchema = new StructType()
      .add("transaction_id", StringType)
      .add("customer_id", StringType)
      .add("amount", DoubleType)
      .add("avg_amount_30d", DoubleType)
      .add("merchant_category", StringType)
      .add("payment_method", StringType)
      .add("country", StringType)
      .add("transaction_time", StringType)
      .add("transactions_last_10min", IntegerType)
      .add("distance_from_home_km", DoubleType)
      .add("is_new_device", IntegerType)
      .add("account_age_days", IntegerType)
      .add("is_fraud", IntegerType)
      .add("fraud_type", StringType)

    // 2. Read transactions from Kafka
    val transactions = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "transactions")
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .load()

    // 3. Parse Kafka JSON messages
    val parsedTransactions = transactions
      .select(
        from_json(
          col("value").cast("string"),
          transactionSchema
        ).alias("data")
      )
      .select("data.*")
      .filter(col("transaction_id").isNotNull)

    // 4. Calculate fraud risk score
    val scoredTransactions = parsedTransactions
      .withColumn(
        "risk_score",
        when(
          col("amount") > col("avg_amount_30d") * 3, 30
        ).otherwise(0) +
        when(col("distance_from_home_km") > 100, 25)
          .otherwise(0) +
        when(col("is_new_device") === 1, 20)
          .otherwise(0) +
        when(col("transactions_last_10min") >= 5, 15)
          .otherwise(0) +
        when(col("account_age_days") < 30, 10)
          .otherwise(0)
      )

    // 5. Classify fraud transactions
    // 5. Classify transactions and preserve all original columns
val fraudResults = scoredTransactions
  .withColumn("transaction_time", to_timestamp(col("transaction_time")))
  .withColumn(
    "fraud_status",
    when(col("risk_score") >= 50, "SUSPICIOUS")
      .otherwise("NORMAL")
  )
  .withColumn(
    "risk_level",
    when(col("risk_score") >= 70, "HIGH")
      .when(col("risk_score") >= 50, "MEDIUM")
      .otherwise("LOW")
  )
  .select(
    col("transaction_id"),
    col("account_age_days"),
    col("amount"),
    col("avg_amount_30d"),
    col("country"),
    col("customer_id"),
    col("distance_from_home_km"),
    col("fraud_status"),
    col("fraud_type"),
    col("is_fraud"),
    col("is_new_device"),
    col("merchant_category"),
    col("payment_method"),
    col("risk_level"),
    col("risk_score"),
    col("transaction_time"),
    col("transactions_last_10min")
  )

    // 6. Save results to Cassandra
    // 6. Save complete transaction results to Cassandra

val query = fraudResults.writeStream
  .outputMode("append")
  .option(
    "checkpointLocation",
    "../data/spark-checkpoint/fraud-stream-v2"
  )
  .foreachBatch {
    (batchDF: org.apache.spark.sql.DataFrame, batchId: Long) =>

      println(s"Processing batch: $batchId")

      batchDF.show(20, false)

      val session = CqlSession.builder()
        .addContactPoint(
          new InetSocketAddress("127.0.0.1", 9042)
        )
        .withLocalDatacenter("datacenter1")
        .withKeyspace("fraud_detection")
        .build()

      try {

        val prepared = session.prepare(
          """
            INSERT INTO transactions (
              transaction_id,
              account_age_days,
              amount,
              avg_amount_30d,
              country,
              customer_id,
              distance_from_home_km,
              fraud_status,
              fraud_type,
              is_fraud,
              is_new_device,
              merchant_category,
              payment_method,
              risk_level,
              risk_score,
              transaction_time,
              transactions_last_10min
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          """
        )

        batchDF.collect().foreach { row =>

          val timestamp =
            row.getAs[java.sql.Timestamp]("transaction_time")

          val statement = prepared.bind()
            .setString(0, row.getAs[String]("transaction_id"))
            .setInt(1, row.getAs[Int]("account_age_days"))
            .setDouble(2, row.getAs[Double]("amount"))
            .setDouble(3, row.getAs[Double]("avg_amount_30d"))
            .setString(4, row.getAs[String]("country"))
            .setString(5, row.getAs[String]("customer_id"))
            .setDouble(6, row.getAs[Double]("distance_from_home_km"))
            .setString(7, row.getAs[String]("fraud_status"))
            .setString(8, row.getAs[String]("fraud_type"))
            .setInt(9, row.getAs[Int]("is_fraud"))
            .setInt(10, row.getAs[Int]("is_new_device"))
            .setString(11, row.getAs[String]("merchant_category"))
            .setString(12, row.getAs[String]("payment_method"))
            .setString(13, row.getAs[String]("risk_level"))
            .setInt(14, row.getAs[Int]("risk_score"))
            .setInstant(15, timestamp.toInstant)
            .setInt(16, row.getAs[Int]("transactions_last_10min"))

          session.execute(statement)
        }

        println(
          s"Batch $batchId saved completely to Cassandra."
        )

      } finally {
        session.close()
      }
  }
  .start()

query.awaitTermination()
  }
}
