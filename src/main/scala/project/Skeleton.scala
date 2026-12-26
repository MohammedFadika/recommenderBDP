package project

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._ 

object Skeleton {
  def main(args: Array[String]): Unit = {
    require( args.length == 1, "Usage: Skeleton <input-jsonl-path>" )
    val inputPath = args(0)

    val spark = SparkSession.builder().appName("Skeleton").getOrCreate()    // sparksession
    spark.sparkContext.setLogLevel("WARN")     // muting unecessary loginfos 
    val rawData = spark.read.json(inputPath)
    rawData.printSchema()

    // flatening the nested array 
    val eventsData = rawData.select(
                      col("session"),
                      explode(col("events")).as("event")
                    ).select(
                      col("session"),
                      col("event.aid").as("aid"),
                      col("event.ts").as("ts"),
                      col("event.type").as("type")
                    )
    eventsData.cache() // caching the result for subsequent calc 

    // most, clicked, carted, ordered
    val eventsType = Seq("clicks", "carts", "orders")

    for (event <- eventsType) {
        val topEvent = eventsData
            .filter(col("type") === event)
            .groupBy(col("aid"))
            .count()
            .orderBy(desc("count"))      // highest count first 
            .first()                   // return the single top row
        println(s"Most $event : ${topEvent.getLong(0)} with ${topEvent.getLong(1)} count")
    }

    // conversion rate : cart to order
    val conversionRates = eventsData
        .groupBy("aid")
        .agg(
          sum(when(col("type") === "carts", 1).otherwise(0)).as("carted_count"),
          sum(when(col("type") === "orders", 1).otherwise(0)).as("orders_count")
        )
        .filter(col("carted_count") > 0)
        .withColumn("conversion_rate", col("orders_count") / col("carted_count"))
        .orderBy(desc("conversion_rate"), desc("carted_count"))

    conversionRates.show(6)

    // length of session directly from the array (no shuffle)
    val sessionLengths = rawData
      .select(
        col("session"),
        size(col("events")).as("session_length")
      )

    // Summary statistics (count, mean, stddev, min, 25%, 50% median, 75%, max)
    sessionLengths.select("session_length").summary().show()

    // Frequency distribution for sessions 
    val lengthDistribution = sessionLengths
      .groupBy("session_length")
      .count()
      .orderBy("session_length")

    lengthDistribution.show(10)

    //  from first click to order ( seconds)
    val firstClickToOrder = eventsData
      .groupBy("session")
      .agg(
        min(when(col("type") === "clicks", col("ts"))).as("first_click_ts"),
        min(when(col("type") === "orders", col("ts"))).as("first_order_ts")
      )
      .withColumn("delta_sec", (col("first_order_ts") - col("first_click_ts")) / 1000.0)
      .filter(col("delta_sec") > 0) // automatically drops nulls 

    // Compute Geometric Mean and Median
    val stats = firstClickToOrder.agg(
      exp(avg(log(col("delta_sec")))).as("geom_mean_sec"),
      percentile_approx(col("delta_sec"), lit(0.5), lit(10000)).as("median_sec")
    )

    stats.show()
        
    spark.stop()
  
}
}
